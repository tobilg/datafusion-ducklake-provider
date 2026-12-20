#[cfg(feature = "sqlite")]
async fn ducklake_transaction_alter_column_nullability_dataframe(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Ok(DFStatement::Statement(statement)) =
        ctx.state().sql_to_statement(sql, &DFDialect::DuckDB)
    else {
        return Ok(None);
    };
    let Some(change) = ducklake_alter_column_nullability_sql(statement.as_ref())? else {
        return Ok(None);
    };
    let provider = match ctx.table_provider(change.table_ref.clone()).await {
        Ok(provider) => provider,
        Err(_) => return Ok(None),
    };
    if !change.nulls_allowed {
        validate_transaction_set_not_null_has_no_nulls(ctx, &change).await?;
    }
    if alter_ducklake_provider_column_nullability_existing_values_validated(
        provider.as_ref(),
        &change.column_path,
        change.nulls_allowed,
    )
    .await?
    {
        return Ok(Some(empty_dataframe(ctx)));
    }
    Ok(None)
}

#[cfg(feature = "sqlite")]
fn ducklake_alter_column_nullability_sql(
    statement: &SQLStatement,
) -> Result<Option<DuckLakeAlterColumnNullabilitySql>> {
    let SQLStatement::AlterTable(alter) = statement else {
        return Ok(None);
    };
    let [operation] = alter.operations.as_slice() else {
        return Ok(None);
    };
    let AlterTableOperation::AlterColumn { column_name, op } = operation else {
        return Ok(None);
    };
    let nulls_allowed = match op {
        AlterColumnOperation::SetNotNull => false,
        AlterColumnOperation::DropNotNull => true,
        _ => return Ok(None),
    };
    if alter.if_exists || alter.only || alter.location.is_some() || alter.on_cluster.is_some() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake ALTER COLUMN SET/DROP NOT NULL with ALTER TABLE modifiers is not supported"
                .into(),
        ));
    }
    if alter.table_type.is_some() {
        return Ok(None);
    }
    let table_ref = object_name_to_table_reference(&alter.name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake ALTER TABLE expects a one-, two-, or three-part table name, got {}",
            alter.name
        ))
    })?;
    let table_sql = object_name_to_quoted_sql(&alter.name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake ALTER TABLE expects a SQL identifier table name, got {}",
            alter.name
        ))
    })?;
    Ok(Some(DuckLakeAlterColumnNullabilitySql {
        table_ref,
        table_sql,
        column_path: vec![column_name.value.clone()],
        column_sql: quote_sql_identifier(&column_name.value),
        nulls_allowed,
    }))
}

#[cfg(feature = "sqlite")]
async fn validate_transaction_set_not_null_has_no_nulls(
    ctx: &SessionContext,
    change: &DuckLakeAlterColumnNullabilitySql,
) -> Result<()> {
    let sql = format!(
        "SELECT COUNT(*) AS null_count FROM {} WHERE {} IS NULL",
        change.table_sql, change.column_sql
    );
    let batches = ctx.sql(&sql).await?.collect().await?;
    let mut null_count = 0_u64;
    for batch in batches {
        if batch.num_columns() != 1 {
            return Err(DataFusionError::Plan(format!(
                "DuckLake SET NOT NULL validation returned {} columns",
                batch.num_columns()
            )));
        }
        if batch.num_rows() != 1 {
            return Err(DataFusionError::Plan(format!(
                "DuckLake SET NOT NULL validation returned {} rows",
                batch.num_rows()
            )));
        }
        let value = ScalarValue::try_from_array(batch.column(0).as_ref(), 0)?;
        null_count += scalar_count_value_to_u64(&value)?;
    }
    if null_count > 0 {
        return Err(DataFusionError::Execution(format!(
            "Cannot SET NOT NULL on column {} - the column has NULL values",
            change.column_path.join(".")
        )));
    }
    Ok(())
}

#[cfg(feature = "sqlite")]
fn scalar_count_value_to_u64(value: &ScalarValue) -> Result<u64> {
    match value {
        ScalarValue::Int64(Some(value)) if *value >= 0 => Ok(*value as u64),
        ScalarValue::UInt64(Some(value)) => Ok(*value),
        ScalarValue::UInt32(Some(value)) => Ok(u64::from(*value)),
        other => Err(DataFusionError::Plan(format!(
            "DuckLake SET NOT NULL validation returned non-count value {other:?}"
        ))),
    }
}

#[cfg(feature = "sqlite")]
fn object_name_to_quoted_sql(name: &ObjectName) -> Option<String> {
    let parts = object_name_ident_values(name)?;
    Some(
        parts
            .iter()
            .map(|part| quote_sql_identifier(part))
            .collect::<Vec<_>>()
            .join("."),
    )
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn quote_sql_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

async fn ducklake_alter_column_nullability_dataframe(
    ctx: &SessionContext,
    statement: &DFStatement,
) -> Result<Option<DataFrame>> {
    ducklake_alter_column_nullability_dataframe_with_path(ctx, statement, None).await
}

async fn ducklake_nested_alter_column_nullability_dataframe_for_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Some(rewrite) = rewrite_ducklake_nested_alter_column_nullability_sql(sql) else {
        return Ok(None);
    };
    let statement = ctx
        .state()
        .sql_to_statement(&rewrite.sql, &DFDialect::DuckDB)?;
    ducklake_alter_column_nullability_dataframe_with_path(
        ctx,
        &statement,
        Some(rewrite.column_path),
    )
    .await
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NestedAlterColumnNullabilityRewrite {
    sql: String,
    column_path: Vec<String>,
}

fn rewrite_ducklake_nested_alter_column_nullability_sql(
    sql: &str,
) -> Option<NestedAlterColumnNullabilityRewrite> {
    let tokens = Tokenizer::new(&DuckDbDialect {}, sql).tokenize().ok()?;
    let significant = tokens
        .iter()
        .enumerate()
        .filter(|(_, token)| !matches!(token, Token::Whitespace(_) | Token::EOF))
        .collect::<Vec<_>>();
    if !token_is_word(significant.first()?.1, "ALTER")
        || !token_is_word(significant.get(1)?.1, "TABLE")
    {
        return None;
    }
    let alter_pos = significant
        .iter()
        .enumerate()
        .skip(2)
        .find_map(|(pos, (_, token))| token_is_word(token, "ALTER").then_some(pos))?;
    let mut pos = alter_pos + 1;
    let had_column_keyword = token_is_word(significant.get(pos)?.1, "COLUMN");
    if had_column_keyword {
        pos += 1;
    }

    let path_start_pos = pos;
    let mut column_path = Vec::new();
    let mut saw_period = false;
    loop {
        let (_, token) = significant.get(pos)?;
        let Token::Word(word) = token else {
            return None;
        };
        column_path.push(word.value.clone());
        pos += 1;
        if matches!(
            significant.get(pos).map(|(_, token)| *token),
            Some(Token::Period)
        ) {
            saw_period = true;
            pos += 1;
            continue;
        }
        break;
    }
    if !saw_period || column_path.len() < 2 {
        return None;
    }
    let is_set_not_null = token_is_word(significant.get(pos)?.1, "SET")
        && token_is_word(significant.get(pos + 1)?.1, "NOT")
        && token_is_word(significant.get(pos + 2)?.1, "NULL");
    let is_drop_not_null = token_is_word(significant.get(pos)?.1, "DROP")
        && token_is_word(significant.get(pos + 1)?.1, "NOT")
        && token_is_word(significant.get(pos + 2)?.1, "NULL");
    if !is_set_not_null && !is_drop_not_null {
        return None;
    }

    let path_start_idx = significant[path_start_pos].0;
    let path_end_idx = significant[pos - 1].0;
    let quoted_path = column_path.join(".");
    let mut rewritten = String::new();
    for (idx, token) in tokens.iter().enumerate() {
        if idx == path_start_idx {
            if !had_column_keyword {
                rewritten.push_str("COLUMN ");
            }
            rewritten.push_str(&Token::make_word(&quoted_path, Some('"')).to_string());
        } else if idx > path_start_idx && idx <= path_end_idx {
            continue;
        } else {
            rewritten.push_str(&token.to_string());
        }
    }

    Some(NestedAlterColumnNullabilityRewrite {
        sql: rewritten,
        column_path,
    })
}

async fn ducklake_alter_column_nullability_dataframe_with_path(
    ctx: &SessionContext,
    statement: &DFStatement,
    column_path: Option<Vec<String>>,
) -> Result<Option<DataFrame>> {
    let DFStatement::Statement(statement) = statement else {
        return Ok(None);
    };
    let SQLStatement::AlterTable(alter) = statement.as_ref() else {
        return Ok(None);
    };
    let [operation] = alter.operations.as_slice() else {
        return Ok(None);
    };
    let AlterTableOperation::AlterColumn { column_name, op } = operation else {
        return Ok(None);
    };
    let nulls_allowed = match op {
        AlterColumnOperation::SetNotNull => false,
        AlterColumnOperation::DropNotNull => true,
        _ => return Ok(None),
    };
    if alter.if_exists || alter.only || alter.location.is_some() || alter.on_cluster.is_some() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake ALTER COLUMN SET/DROP NOT NULL with ALTER TABLE modifiers is not supported"
                .into(),
        ));
    }
    if alter.table_type.is_some() {
        return Ok(None);
    }
    let table_ref = object_name_to_table_reference(&alter.name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake ALTER TABLE expects a one-, two-, or three-part table name, got {}",
            alter.name
        ))
    })?;
    let provider = match ctx.table_provider(table_ref).await {
        Ok(provider) => provider,
        Err(_) => return Ok(None),
    };
    let column_path = column_path.unwrap_or_else(|| vec![column_name.value.clone()]);
    if alter_ducklake_provider_column_nullability(provider.as_ref(), &column_path, nulls_allowed)
        .await?
    {
        return Ok(Some(empty_dataframe(ctx)));
    }
    Ok(None)
}

async fn ducklake_alter_column_default_dataframe(
    ctx: &SessionContext,
    statement: &DFStatement,
) -> Result<Option<DataFrame>> {
    ducklake_alter_column_default_dataframe_with_path(ctx, statement, None).await
}

async fn ducklake_nested_alter_column_default_dataframe_for_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Some(rewrite) = rewrite_ducklake_nested_alter_column_default_sql(sql) else {
        return Ok(None);
    };
    let statement = ctx
        .state()
        .sql_to_statement(&rewrite.sql, &DFDialect::DuckDB)?;
    ducklake_alter_column_default_dataframe_with_path(ctx, &statement, Some(rewrite.column_path))
        .await
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NestedAlterColumnDefaultRewrite {
    sql: String,
    column_path: Vec<String>,
}

fn rewrite_ducklake_nested_alter_column_default_sql(
    sql: &str,
) -> Option<NestedAlterColumnDefaultRewrite> {
    let tokens = Tokenizer::new(&DuckDbDialect {}, sql).tokenize().ok()?;
    let significant = tokens
        .iter()
        .enumerate()
        .filter(|(_, token)| !matches!(token, Token::Whitespace(_) | Token::EOF))
        .collect::<Vec<_>>();
    if !token_is_word(significant.first()?.1, "ALTER")
        || !token_is_word(significant.get(1)?.1, "TABLE")
    {
        return None;
    }
    let alter_pos = significant
        .iter()
        .enumerate()
        .skip(2)
        .find_map(|(pos, (_, token))| token_is_word(token, "ALTER").then_some(pos))?;
    let mut pos = alter_pos + 1;
    let had_column_keyword = token_is_word(significant.get(pos)?.1, "COLUMN");
    if had_column_keyword {
        pos += 1;
    }

    let path_start_pos = pos;
    let mut column_path = Vec::new();
    let mut saw_period = false;
    loop {
        let (_, token) = significant.get(pos)?;
        let Token::Word(word) = token else {
            return None;
        };
        column_path.push(word.value.clone());
        pos += 1;
        if matches!(
            significant.get(pos).map(|(_, token)| *token),
            Some(Token::Period)
        ) {
            saw_period = true;
            pos += 1;
            continue;
        }
        break;
    }
    if !saw_period || column_path.len() < 2 {
        return None;
    }
    let is_set_default = token_is_word(significant.get(pos)?.1, "SET")
        && token_is_word(significant.get(pos + 1)?.1, "DEFAULT");
    let is_drop_default = token_is_word(significant.get(pos)?.1, "DROP")
        && token_is_word(significant.get(pos + 1)?.1, "DEFAULT");
    if !is_set_default && !is_drop_default {
        return None;
    }

    let path_start_idx = significant[path_start_pos].0;
    let path_end_idx = significant[pos - 1].0;
    let quoted_path = column_path.join(".");
    let mut rewritten = String::new();
    for (idx, token) in tokens.iter().enumerate() {
        if idx == path_start_idx {
            if !had_column_keyword {
                rewritten.push_str("COLUMN ");
            }
            rewritten.push_str(&Token::make_word(&quoted_path, Some('"')).to_string());
        } else if idx > path_start_idx && idx <= path_end_idx {
            continue;
        } else {
            rewritten.push_str(&token.to_string());
        }
    }

    Some(NestedAlterColumnDefaultRewrite {
        sql: rewritten,
        column_path,
    })
}

async fn ducklake_alter_column_default_dataframe_with_path(
    ctx: &SessionContext,
    statement: &DFStatement,
    column_path: Option<Vec<String>>,
) -> Result<Option<DataFrame>> {
    let DFStatement::Statement(statement) = statement else {
        return Ok(None);
    };
    let SQLStatement::AlterTable(alter) = statement.as_ref() else {
        return Ok(None);
    };
    let [operation] = alter.operations.as_slice() else {
        return Ok(None);
    };
    let AlterTableOperation::AlterColumn { column_name, op } = operation else {
        return Ok(None);
    };
    let spec = match op {
        AlterColumnOperation::SetDefault { value } => ducklake_column_default_spec(value)?,
        AlterColumnOperation::DropDefault => DuckLakeColumnDefaultSpec {
            default_value: Some("NULL".to_string()),
            default_value_type: Some("literal".to_string()),
            default_value_dialect: Some("duckdb".to_string()),
        },
        _ => return Ok(None),
    };
    if alter.if_exists || alter.only || alter.location.is_some() || alter.on_cluster.is_some() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake ALTER COLUMN SET/DROP DEFAULT with ALTER TABLE modifiers is not supported"
                .into(),
        ));
    }
    if alter.table_type.is_some() {
        return Ok(None);
    }
    let table_ref = object_name_to_table_reference(&alter.name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake ALTER TABLE expects a one-, two-, or three-part table name, got {}",
            alter.name
        ))
    })?;
    let provider = match ctx.table_provider(table_ref.clone()).await {
        Ok(provider) => provider,
        Err(_) => return Ok(None),
    };
    let column_path = column_path.unwrap_or_else(|| vec![column_name.value.clone()]);
    if let Some(refreshed) =
        alter_ducklake_provider_column_default(provider.as_ref(), &column_path, spec).await?
    {
        if refresh_catalog_backed_ducklake_table(ctx, &table_ref).await? {
            return Ok(Some(empty_dataframe(ctx)));
        }
        ctx.deregister_table(table_ref.clone())?;
        ctx.register_table(table_ref, refreshed)?;
        return Ok(Some(empty_dataframe(ctx)));
    }
    Ok(None)
}

async fn ducklake_alter_column_type_dataframe(
    ctx: &SessionContext,
    statement: &DFStatement,
) -> Result<Option<DataFrame>> {
    ducklake_alter_column_type_dataframe_with_path(ctx, statement, None).await
}

async fn ducklake_nested_alter_column_type_dataframe_for_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Some(rewrite) = rewrite_ducklake_nested_alter_column_type_sql(sql) else {
        return Ok(None);
    };
    let parser_sql =
        rewrite_duckdb_map_type_syntax_sql(&rewrite.sql).unwrap_or_else(|| rewrite.sql.clone());
    match ctx
        .state()
        .sql_to_statement(&parser_sql, &DFDialect::DuckDB)
    {
        Ok(statement) => {
            ducklake_alter_column_type_dataframe_with_path(
                ctx,
                &statement,
                Some(rewrite.column_path),
            )
            .await
        }
        Err(_) => {
            ducklake_raw_alter_column_type_dataframe(ctx, &rewrite.sql, Some(rewrite.column_path))
                .await
        }
    }
}

async fn ducklake_map_type_alter_column_type_dataframe_for_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    if rewrite_duckdb_map_type_syntax_sql(sql).is_none() {
        return Ok(None);
    }
    ducklake_raw_alter_column_type_dataframe(ctx, sql, None).await
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NestedAlterColumnTypeRewrite {
    sql: String,
    column_path: Vec<String>,
}

fn rewrite_ducklake_nested_alter_column_type_sql(
    sql: &str,
) -> Option<NestedAlterColumnTypeRewrite> {
    let tokens = Tokenizer::new(&DuckDbDialect {}, sql).tokenize().ok()?;
    let significant = tokens
        .iter()
        .enumerate()
        .filter(|(_, token)| !matches!(token, Token::Whitespace(_) | Token::EOF))
        .collect::<Vec<_>>();
    if !token_is_word(significant.first()?.1, "ALTER")
        || !token_is_word(significant.get(1)?.1, "TABLE")
    {
        return None;
    }
    let alter_pos = significant
        .iter()
        .enumerate()
        .skip(2)
        .find_map(|(pos, (_, token))| token_is_word(token, "ALTER").then_some(pos))?;
    let mut pos = alter_pos + 1;
    let had_column_keyword = token_is_word(significant.get(pos)?.1, "COLUMN");
    if had_column_keyword {
        pos += 1;
    }

    let path_start_pos = pos;
    let mut column_path = Vec::new();
    let mut saw_period = false;
    loop {
        let (_, token) = significant.get(pos)?;
        let Token::Word(word) = token else {
            return None;
        };
        column_path.push(word.value.clone());
        pos += 1;
        if matches!(
            significant.get(pos).map(|(_, token)| *token),
            Some(Token::Period)
        ) {
            saw_period = true;
            pos += 1;
            continue;
        }
        break;
    }
    if !saw_period || column_path.len() < 2 || !token_is_word(significant.get(pos)?.1, "SET") {
        return None;
    }
    let set_type_idx = if token_is_word(significant.get(pos + 1)?.1, "TYPE") {
        Some(significant[pos + 1].0)
    } else {
        None
    };

    let path_start_idx = significant[path_start_pos].0;
    let path_end_idx = significant[pos - 1].0;
    let quoted_path = column_path.join(".");
    let mut rewritten = String::new();
    for (idx, token) in tokens.iter().enumerate() {
        if idx == path_start_idx {
            if !had_column_keyword {
                rewritten.push_str("COLUMN ");
            }
            rewritten.push_str(&Token::make_word(&quoted_path, Some('"')).to_string());
        } else if idx > path_start_idx && idx <= path_end_idx {
            continue;
        } else if Some(idx) == set_type_idx {
            rewritten.push_str("DATA TYPE");
        } else {
            rewritten.push_str(&token.to_string());
        }
    }

    Some(NestedAlterColumnTypeRewrite {
        sql: rewritten,
        column_path,
    })
}

fn rewrite_duckdb_map_type_syntax_sql(sql: &str) -> Option<String> {
    let tokens = Tokenizer::new(&DuckDbDialect {}, sql).tokenize().ok()?;
    let significant = tokens
        .iter()
        .enumerate()
        .filter(|(_, token)| !matches!(token, Token::Whitespace(_) | Token::EOF))
        .collect::<Vec<_>>();
    if !token_is_word(significant.first()?.1, "ALTER")
        || !token_is_word(significant.get(1)?.1, "TABLE")
    {
        return None;
    }

    let set_pos = significant
        .iter()
        .enumerate()
        .find_map(|(pos, (_, token))| token_is_word(token, "SET").then_some(pos))?;
    let type_pos = if token_is_word(significant.get(set_pos + 1)?.1, "DATA")
        && token_is_word(significant.get(set_pos + 2)?.1, "TYPE")
    {
        set_pos + 2
    } else if token_is_word(significant.get(set_pos + 1)?.1, "TYPE") {
        set_pos + 1
    } else {
        return None;
    };
    let type_start_pos = type_pos + 1;

    let mut paren_stack: Vec<Option<usize>> = Vec::new();
    let mut map_open_tokens = HashSet::new();
    let mut map_close_tokens = HashSet::new();
    for pos in type_start_pos..significant.len() {
        let (token_idx, token) = significant[pos];
        match token {
            Token::LParen => {
                let is_map = pos > type_start_pos && token_is_word(significant[pos - 1].1, "MAP");
                if is_map {
                    map_open_tokens.insert(token_idx);
                    paren_stack.push(Some(token_idx));
                } else {
                    paren_stack.push(None);
                }
            }
            Token::RParen => {
                let open = paren_stack.pop()?;
                if open.is_some() {
                    map_close_tokens.insert(token_idx);
                }
            }
            _ => {}
        }
    }
    if map_open_tokens.is_empty() {
        return None;
    }

    let mut rewritten = String::new();
    for (idx, token) in tokens.iter().enumerate() {
        if map_open_tokens.contains(&idx) {
            rewritten.push('<');
        } else if map_close_tokens.contains(&idx) {
            rewritten.push('>');
        } else {
            rewritten.push_str(&token.to_string());
        }
    }
    Some(rewritten)
}

#[derive(Debug)]
struct RawAlterColumnType {
    table_name: ObjectName,
    column_path: Vec<String>,
    data_type: ColumnTypeTree,
}

fn parse_raw_alter_column_type(sql: &str) -> Result<Option<RawAlterColumnType>> {
    let dialect = DuckDbDialect {};
    let mut parser = Parser::new(&dialect)
        .try_with_sql(sql)
        .map_err(|err| DataFusionError::Plan(format!("DuckLake ALTER parse error: {err}")))?;
    if !parser.parse_keyword(Keyword::ALTER) {
        return Ok(None);
    }
    if !parser.parse_keyword(Keyword::TABLE) {
        return Ok(None);
    }
    let table_name = parser
        .parse_object_name(true)
        .map_err(|err| DataFusionError::Plan(format!("DuckLake ALTER TABLE parse error: {err}")))?;
    if !parser.parse_keyword(Keyword::ALTER) {
        return Ok(None);
    }
    let _ = parser.parse_keyword(Keyword::COLUMN);
    let column_name = parser.parse_object_name(false).map_err(|err| {
        DataFusionError::Plan(format!("DuckLake ALTER COLUMN name parse error: {err}"))
    })?;
    if !parser.parse_keyword(Keyword::SET) {
        return Ok(None);
    }
    if parser.parse_keyword(Keyword::DATA) {
        parser.expect_keyword(Keyword::TYPE).map_err(|err| {
            DataFusionError::Plan(format!("DuckLake ALTER COLUMN type parse error: {err}"))
        })?;
    } else if !parser.parse_keyword(Keyword::TYPE) {
        return Ok(None);
    }
    let data_type_sql = raw_alter_column_type_expression_sql(sql).ok_or_else(|| {
        DataFusionError::Plan("DuckLake ALTER COLUMN data type is missing".into())
    })?;
    let data_type = ducklake_column_type_tree_from_sql_type_expression(&data_type_sql)?;
    let column_path = object_name_to_column_path(&column_name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake ALTER COLUMN expects a simple column path, got {column_name}"
        ))
    })?;
    Ok(Some(RawAlterColumnType {
        table_name,
        column_path,
        data_type,
    }))
}

fn raw_alter_column_type_expression_sql(sql: &str) -> Option<String> {
    let tokens = Tokenizer::new(&DuckDbDialect {}, sql).tokenize().ok()?;
    let significant = tokens
        .iter()
        .enumerate()
        .filter(|(_, token)| !matches!(token, Token::Whitespace(_) | Token::EOF))
        .collect::<Vec<_>>();
    if !token_is_word(significant.first()?.1, "ALTER")
        || !token_is_word(significant.get(1)?.1, "TABLE")
    {
        return None;
    }

    let set_pos = significant
        .iter()
        .enumerate()
        .find_map(|(pos, (_, token))| token_is_word(token, "SET").then_some(pos))?;
    let type_pos = if token_is_word(significant.get(set_pos + 1)?.1, "DATA")
        && token_is_word(significant.get(set_pos + 2)?.1, "TYPE")
    {
        set_pos + 2
    } else if token_is_word(significant.get(set_pos + 1)?.1, "TYPE") {
        set_pos + 1
    } else {
        return None;
    };
    let type_start = significant.get(type_pos + 1)?.0;
    let mut type_end = significant.last()?.0;
    if matches!(tokens.get(type_end), Some(Token::SemiColon)) {
        type_end = significant.get(significant.len().checked_sub(2)?)?.0;
    }
    if type_end < type_start {
        return None;
    }

    let mut type_sql = String::new();
    for token in &tokens[type_start..=type_end] {
        type_sql.push_str(&token.to_string());
    }
    Some(type_sql)
}

fn ducklake_column_type_tree_from_sql_type_expression(sql: &str) -> Result<ColumnTypeTree> {
    let sql = sql.trim();
    if sql.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake data type expression is empty".into(),
        ));
    }
    if let Some(element_sql) = strip_trailing_list_suffix(sql) {
        let mut child = ducklake_column_type_tree_from_sql_type_expression(element_sql)?;
        child.column_name = "element".to_string();
        return Ok(ColumnTypeTree {
            column_name: String::new(),
            column_type: "list".to_string(),
            nulls_allowed: true,
            children: vec![child],
        });
    }
    if let Some(inner) = type_constructor_args(sql, "MAP") {
        let args = split_top_level_commas(inner);
        if args.len() != 2 {
            return Err(DataFusionError::Plan(format!(
                "DuckLake MAP type expects two arguments, got {}",
                args.len()
            )));
        }
        let mut key = ducklake_column_type_tree_from_sql_type_expression(args[0])?;
        key.column_name = "key".to_string();
        let mut value = ducklake_column_type_tree_from_sql_type_expression(args[1])?;
        value.column_name = "value".to_string();
        return Ok(ColumnTypeTree {
            column_name: String::new(),
            column_type: "map".to_string(),
            nulls_allowed: true,
            children: vec![key, value],
        });
    }
    if let Some(inner) = type_constructor_args(sql, "STRUCT") {
        let fields = split_top_level_commas(inner);
        let mut children = Vec::with_capacity(fields.len());
        let mut names = HashSet::with_capacity(fields.len());
        for field in fields {
            let (name, field_type) = split_struct_field_type(field)?;
            if !names.insert(name.to_ascii_lowercase()) {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake STRUCT field {name} is duplicated"
                )));
            }
            let mut child = ducklake_column_type_tree_from_sql_type_expression(field_type)?;
            child.column_name = name;
            children.push(child);
        }
        return Ok(ColumnTypeTree {
            column_name: String::new(),
            column_type: "struct".to_string(),
            nulls_allowed: true,
            children,
        });
    }

    Ok(ColumnTypeTree {
        column_name: String::new(),
        column_type: ducklake_type_from_sql_type(&parse_scalar_sql_data_type_expression(sql)?)?,
        nulls_allowed: true,
        children: Vec::new(),
    })
}

fn strip_trailing_list_suffix(sql: &str) -> Option<&str> {
    let sql = sql.trim_end();
    sql.strip_suffix("[]").map(str::trim_end)
}

fn type_constructor_args<'a>(sql: &'a str, constructor: &str) -> Option<&'a str> {
    let trimmed = sql.trim();
    if !trimmed
        .get(..constructor.len())?
        .eq_ignore_ascii_case(constructor)
    {
        return None;
    }
    let rest = trimmed.get(constructor.len()..)?.trim_start();
    if !rest.starts_with('(') || !rest.ends_with(')') {
        return None;
    }
    if matching_close_index(rest, 0)? != rest.len() - 1 {
        return None;
    }
    Some(&rest[1..rest.len() - 1])
}

fn matching_close_index(sql: &str, open_idx: usize) -> Option<usize> {
    let mut depth = 0_i64;
    for (idx, ch) in sql.char_indices().skip_while(|(idx, _)| *idx < open_idx) {
        match ch {
            '(' | '[' | '<' => depth += 1,
            ')' | ']' | '>' => {
                depth -= 1;
                if depth == 0 {
                    return Some(idx);
                }
                if depth < 0 {
                    return None;
                }
            }
            _ => {}
        }
    }
    None
}

fn split_struct_field_type(field: &str) -> Result<(String, &str)> {
    let field = field.trim();
    if let Some(rest) = field.strip_prefix('"') {
        let end = rest.find('"').ok_or_else(|| {
            DataFusionError::Plan(format!(
                "DuckLake STRUCT field {field:?} has no closing quote"
            ))
        })?;
        let name = rest[..end].replace("\"\"", "\"");
        let field_type = rest[end + 1..].trim();
        if field_type.is_empty() {
            return Err(DataFusionError::Plan(format!(
                "DuckLake STRUCT field {name} has no type"
            )));
        }
        return Ok((name, field_type));
    }

    let split = field
        .char_indices()
        .find_map(|(idx, ch)| ch.is_whitespace().then_some(idx))
        .ok_or_else(|| {
            DataFusionError::Plan(format!("DuckLake STRUCT field {field:?} has no type"))
        })?;
    let name = field[..split].trim();
    let field_type = field[split..].trim();
    if name.is_empty() || field_type.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake STRUCT field {field:?} is invalid"
        )));
    }
    Ok((name.to_string(), field_type))
}

fn parse_scalar_sql_data_type_expression(sql: &str) -> Result<SQLDataType> {
    let dialect = DuckDbDialect {};
    let mut parser = Parser::new(&dialect)
        .try_with_sql(sql)
        .map_err(|err| DataFusionError::Plan(format!("DuckLake data type parse error: {err}")))?;
    let data_type = parser
        .parse_data_type()
        .map_err(|err| DataFusionError::Plan(format!("DuckLake data type parse error: {err}")))?;
    parser.expect_token(&Token::EOF).map_err(|err| {
        DataFusionError::Plan(format!(
            "DuckLake data type trailing SQL parse error: {err}"
        ))
    })?;
    Ok(data_type)
}

fn object_name_to_column_path(name: &ObjectName) -> Option<Vec<String>> {
    name.0
        .iter()
        .map(|part| part.as_ident().map(|ident| ident.value.clone()))
        .collect()
}

async fn ducklake_raw_alter_column_type_dataframe(
    ctx: &SessionContext,
    sql: &str,
    column_path: Option<Vec<String>>,
) -> Result<Option<DataFrame>> {
    let Some(parsed) = parse_raw_alter_column_type(sql)? else {
        return Ok(None);
    };
    let new_column_type = parsed.data_type;
    let table_ref = object_name_to_table_reference(&parsed.table_name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake ALTER TABLE expects a one-, two-, or three-part table name, got {}",
            parsed.table_name
        ))
    })?;
    let provider = match ctx.table_provider(table_ref.clone()).await {
        Ok(provider) => provider,
        Err(_) => return Ok(None),
    };
    let column_path = column_path.unwrap_or(parsed.column_path);
    let refreshed = if new_column_type.children.is_empty() {
        alter_ducklake_provider_column_type(
            provider.as_ref(),
            &column_path,
            new_column_type.column_type,
        )
        .await?
    } else {
        alter_ducklake_provider_column_type_tree(provider.as_ref(), &column_path, new_column_type)
            .await?
    };
    if let Some(refreshed) = refreshed {
        if refresh_catalog_backed_ducklake_table(ctx, &table_ref).await? {
            return Ok(Some(empty_dataframe(ctx)));
        }
        ctx.deregister_table(table_ref.clone())?;
        ctx.register_table(table_ref, refreshed)?;
        return Ok(Some(empty_dataframe(ctx)));
    }
    Ok(None)
}

async fn ducklake_alter_column_type_dataframe_with_path(
    ctx: &SessionContext,
    statement: &DFStatement,
    column_path: Option<Vec<String>>,
) -> Result<Option<DataFrame>> {
    let DFStatement::Statement(statement) = statement else {
        return Ok(None);
    };
    let SQLStatement::AlterTable(alter) = statement.as_ref() else {
        return Ok(None);
    };
    let [operation] = alter.operations.as_slice() else {
        return Ok(None);
    };
    let AlterTableOperation::AlterColumn { column_name, op } = operation else {
        return Ok(None);
    };
    let AlterColumnOperation::SetDataType {
        data_type, using, ..
    } = op
    else {
        return Ok(None);
    };
    if using.is_some() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake ALTER COLUMN SET DATA TYPE USING expressions are not supported".into(),
        ));
    }
    if alter.if_exists || alter.only || alter.location.is_some() || alter.on_cluster.is_some() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake ALTER COLUMN SET DATA TYPE with ALTER TABLE modifiers is not supported"
                .into(),
        ));
    }
    if alter.table_type.is_some() {
        return Ok(None);
    }
    let new_column_type = ducklake_column_type_tree_from_sql_type(data_type)?;
    let table_ref = object_name_to_table_reference(&alter.name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake ALTER TABLE expects a one-, two-, or three-part table name, got {}",
            alter.name
        ))
    })?;
    let provider = match ctx.table_provider(table_ref.clone()).await {
        Ok(provider) => provider,
        Err(_) => return Ok(None),
    };
    let column_path = column_path.unwrap_or_else(|| vec![column_name.value.clone()]);
    let refreshed = if new_column_type.children.is_empty() {
        alter_ducklake_provider_column_type(
            provider.as_ref(),
            &column_path,
            new_column_type.column_type,
        )
        .await?
    } else {
        alter_ducklake_provider_column_type_tree(provider.as_ref(), &column_path, new_column_type)
            .await?
    };
    if let Some(refreshed) = refreshed {
        if refresh_catalog_backed_ducklake_table(ctx, &table_ref).await? {
            return Ok(Some(empty_dataframe(ctx)));
        }
        ctx.deregister_table(table_ref.clone())?;
        ctx.register_table(table_ref, refreshed)?;
        return Ok(Some(empty_dataframe(ctx)));
    }
    Ok(None)
}

async fn ducklake_rename_column_dataframe(
    ctx: &SessionContext,
    statement: &DFStatement,
) -> Result<Option<DataFrame>> {
    ducklake_rename_column_dataframe_with_path(ctx, statement, None).await
}

async fn ducklake_nested_rename_column_dataframe_for_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Some(rewrite) = rewrite_ducklake_nested_rename_column_sql(sql) else {
        return Ok(None);
    };
    let statement = ctx
        .state()
        .sql_to_statement(&rewrite.sql, &DFDialect::DuckDB)?;
    ducklake_rename_column_dataframe_with_path(ctx, &statement, Some(rewrite.old_column_path)).await
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NestedRenameColumnRewrite {
    sql: String,
    old_column_path: Vec<String>,
}

fn rewrite_ducklake_nested_rename_column_sql(sql: &str) -> Option<NestedRenameColumnRewrite> {
    let tokens = Tokenizer::new(&DuckDbDialect {}, sql).tokenize().ok()?;
    let significant = tokens
        .iter()
        .enumerate()
        .filter(|(_, token)| !matches!(token, Token::Whitespace(_) | Token::EOF))
        .collect::<Vec<_>>();
    if !token_is_word(significant.first()?.1, "ALTER")
        || !token_is_word(significant.get(1)?.1, "TABLE")
    {
        return None;
    }
    let rename_pos = significant
        .iter()
        .position(|(_, token)| token_is_word(token, "RENAME"))?;
    let mut pos = rename_pos + 1;
    let had_column_keyword = token_is_word(significant.get(pos)?.1, "COLUMN");
    if had_column_keyword {
        pos += 1;
    }

    let path_start_pos = pos;
    let mut old_column_path = Vec::new();
    let mut saw_period = false;
    loop {
        let (_, token) = significant.get(pos)?;
        let Token::Word(word) = token else {
            return None;
        };
        old_column_path.push(word.value.clone());
        pos += 1;
        if matches!(
            significant.get(pos).map(|(_, token)| *token),
            Some(Token::Period)
        ) {
            saw_period = true;
            pos += 1;
            continue;
        }
        break;
    }
    if !saw_period || old_column_path.len() < 2 || !token_is_word(significant.get(pos)?.1, "TO") {
        return None;
    }

    let path_start_idx = significant[path_start_pos].0;
    let path_end_idx = significant[pos - 1].0;
    let quoted_path = old_column_path.join(".");
    let mut rewritten = String::new();
    for (idx, token) in tokens.iter().enumerate() {
        if idx == path_start_idx {
            if !had_column_keyword {
                rewritten.push_str("COLUMN ");
            }
            rewritten.push_str(&Token::make_word(&quoted_path, Some('"')).to_string());
        } else if idx > path_start_idx && idx <= path_end_idx {
            continue;
        } else {
            rewritten.push_str(&token.to_string());
        }
    }

    Some(NestedRenameColumnRewrite {
        sql: rewritten,
        old_column_path,
    })
}

async fn ducklake_rename_column_dataframe_with_path(
    ctx: &SessionContext,
    statement: &DFStatement,
    old_column_path: Option<Vec<String>>,
) -> Result<Option<DataFrame>> {
    let DFStatement::Statement(statement) = statement else {
        return Ok(None);
    };
    let SQLStatement::AlterTable(alter) = statement.as_ref() else {
        return Ok(None);
    };
    let [operation] = alter.operations.as_slice() else {
        return Ok(None);
    };
    let AlterTableOperation::RenameColumn {
        old_column_name,
        new_column_name,
    } = operation
    else {
        return Ok(None);
    };
    if alter.if_exists || alter.only || alter.location.is_some() || alter.on_cluster.is_some() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake ALTER TABLE RENAME COLUMN with ALTER TABLE modifiers is not supported".into(),
        ));
    }
    if alter.table_type.is_some() {
        return Ok(None);
    }
    let table_ref = object_name_to_table_reference(&alter.name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake ALTER TABLE expects a one-, two-, or three-part table name, got {}",
            alter.name
        ))
    })?;
    let provider = match ctx.table_provider(table_ref.clone()).await {
        Ok(provider) => provider,
        Err(_) => return Ok(None),
    };
    let old_column_path = old_column_path.unwrap_or_else(|| vec![old_column_name.value.clone()]);
    if let Some(refreshed) =
        rename_ducklake_provider_column(provider.as_ref(), &old_column_path, &new_column_name.value)
            .await?
    {
        if refresh_catalog_backed_ducklake_table(ctx, &table_ref).await? {
            return Ok(Some(empty_dataframe(ctx)));
        }
        ctx.deregister_table(table_ref.clone())?;
        ctx.register_table(table_ref, refreshed)?;
        return Ok(Some(empty_dataframe(ctx)));
    }
    Ok(None)
}

async fn ducklake_alter_add_column_dataframe(
    ctx: &SessionContext,
    statement: &DFStatement,
) -> Result<Option<DataFrame>> {
    ducklake_alter_add_column_dataframe_with_path(ctx, statement, None).await
}

async fn ducklake_nested_add_column_dataframe_for_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Some(rewrite) = rewrite_ducklake_nested_add_column_sql(sql) else {
        return Ok(None);
    };
    let statement = ctx
        .state()
        .sql_to_statement(&rewrite.sql, &DFDialect::DuckDB)?;
    ducklake_alter_add_column_dataframe_with_path(ctx, &statement, Some(rewrite.column_path)).await
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NestedAddColumnRewrite {
    sql: String,
    column_path: Vec<String>,
}

fn rewrite_ducklake_nested_add_column_sql(sql: &str) -> Option<NestedAddColumnRewrite> {
    let tokens = Tokenizer::new(&DuckDbDialect {}, sql).tokenize().ok()?;
    let significant = tokens
        .iter()
        .enumerate()
        .filter(|(_, token)| !matches!(token, Token::Whitespace(_) | Token::EOF))
        .collect::<Vec<_>>();
    if !token_is_word(significant.first()?.1, "ALTER")
        || !token_is_word(significant.get(1)?.1, "TABLE")
    {
        return None;
    }
    let add_pos = significant
        .iter()
        .position(|(_, token)| token_is_word(token, "ADD"))?;
    let mut pos = add_pos + 1;
    if token_is_word(significant.get(pos)?.1, "COLUMN") {
        pos += 1;
    }
    if token_is_word(significant.get(pos)?.1, "IF")
        && token_is_word(significant.get(pos + 1)?.1, "NOT")
        && token_is_word(significant.get(pos + 2)?.1, "EXISTS")
    {
        pos += 3;
    }

    let path_start_pos = pos;
    let mut column_path = Vec::new();
    let mut saw_period = false;
    loop {
        let (_, token) = significant.get(pos)?;
        let Token::Word(word) = token else {
            return None;
        };
        column_path.push(word.value.clone());
        pos += 1;
        if matches!(
            significant.get(pos).map(|(_, token)| *token),
            Some(Token::Period)
        ) {
            saw_period = true;
            pos += 1;
            continue;
        }
        break;
    }
    if !saw_period || column_path.len() < 2 {
        return None;
    }
    let path_start_idx = significant[path_start_pos].0;
    let path_end_idx = significant[pos - 1].0;
    let quoted_path = column_path.join(".");
    let mut rewritten = String::new();
    for (idx, token) in tokens.iter().enumerate() {
        if idx == path_start_idx {
            rewritten.push_str(&Token::make_word(&quoted_path, Some('"')).to_string());
        } else if idx > path_start_idx && idx <= path_end_idx {
            continue;
        } else {
            rewritten.push_str(&token.to_string());
        }
    }

    Some(NestedAddColumnRewrite {
        sql: rewritten,
        column_path,
    })
}

fn token_is_word(token: &Token, expected: &str) -> bool {
    matches!(token, Token::Word(word) if word.value.eq_ignore_ascii_case(expected))
}

async fn ducklake_alter_add_column_dataframe_with_path(
    ctx: &SessionContext,
    statement: &DFStatement,
    column_path: Option<Vec<String>>,
) -> Result<Option<DataFrame>> {
    let DFStatement::Statement(statement) = statement else {
        return Ok(None);
    };
    let SQLStatement::AlterTable(alter) = statement.as_ref() else {
        return Ok(None);
    };
    let [operation] = alter.operations.as_slice() else {
        return Ok(None);
    };
    let AlterTableOperation::AddColumn {
        if_not_exists,
        column_def,
        column_position,
        ..
    } = operation
    else {
        return Ok(None);
    };
    if column_position.is_some() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake ALTER TABLE ADD COLUMN FIRST/AFTER is not supported".into(),
        ));
    }
    if alter.if_exists || alter.only || alter.location.is_some() || alter.on_cluster.is_some() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake ALTER TABLE ADD COLUMN with ALTER TABLE modifiers is not supported".into(),
        ));
    }
    if alter.table_type.is_some() {
        return Ok(None);
    }
    let table_ref = object_name_to_table_reference(&alter.name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake ALTER TABLE expects a one-, two-, or three-part table name, got {}",
            alter.name
        ))
    })?;
    let provider = match ctx.table_provider(table_ref.clone()).await {
        Ok(provider) => provider,
        Err(_) => return Ok(None),
    };
    let mut spec = ducklake_add_column_spec(column_def)?;
    if let Some(column_path) = column_path {
        let Some(column_name) = column_path.last().cloned() else {
            return Err(DataFusionError::Plan(
                "DuckLake ADD COLUMN path is empty".into(),
            ));
        };
        spec.column_name = column_name;
        spec.column_path = column_path;
    }
    if *if_not_exists
        && ducklake_provider_has_column_path(provider.as_ref(), &spec.column_path) == Some(true)
    {
        return Ok(Some(empty_dataframe(ctx)));
    }
    if let Some(refreshed) = alter_ducklake_provider_add_column(provider.as_ref(), spec).await? {
        if refresh_catalog_backed_ducklake_table(ctx, &table_ref).await? {
            return Ok(Some(empty_dataframe(ctx)));
        }
        ctx.deregister_table(table_ref.clone())?;
        ctx.register_table(table_ref, refreshed)?;
        return Ok(Some(empty_dataframe(ctx)));
    }
    Ok(None)
}

async fn ducklake_alter_drop_column_dataframe(
    ctx: &SessionContext,
    statement: &DFStatement,
) -> Result<Option<DataFrame>> {
    ducklake_alter_drop_column_dataframe_with_path(ctx, statement, None).await
}

async fn ducklake_nested_drop_column_dataframe_for_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Some(rewrite) = rewrite_ducklake_nested_drop_column_sql(sql) else {
        return Ok(None);
    };
    let statement = ctx
        .state()
        .sql_to_statement(&rewrite.sql, &DFDialect::DuckDB)?;
    ducklake_alter_drop_column_dataframe_with_path(ctx, &statement, Some(rewrite.column_path)).await
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NestedDropColumnRewrite {
    sql: String,
    column_path: Vec<String>,
}

fn rewrite_ducklake_nested_drop_column_sql(sql: &str) -> Option<NestedDropColumnRewrite> {
    let tokens = Tokenizer::new(&DuckDbDialect {}, sql).tokenize().ok()?;
    let significant = tokens
        .iter()
        .enumerate()
        .filter(|(_, token)| !matches!(token, Token::Whitespace(_) | Token::EOF))
        .collect::<Vec<_>>();
    if !token_is_word(significant.first()?.1, "ALTER")
        || !token_is_word(significant.get(1)?.1, "TABLE")
    {
        return None;
    }
    let drop_pos = significant
        .iter()
        .position(|(_, token)| token_is_word(token, "DROP"))?;
    let mut pos = drop_pos + 1;
    if token_is_word(significant.get(pos)?.1, "COLUMN") {
        pos += 1;
    }
    if token_is_word(significant.get(pos)?.1, "IF")
        && token_is_word(significant.get(pos + 1)?.1, "EXISTS")
    {
        pos += 2;
    }

    let path_start_pos = pos;
    let mut column_path = Vec::new();
    let mut saw_period = false;
    loop {
        let (_, token) = significant.get(pos)?;
        let Token::Word(word) = token else {
            return None;
        };
        column_path.push(word.value.clone());
        pos += 1;
        if matches!(
            significant.get(pos).map(|(_, token)| *token),
            Some(Token::Period)
        ) {
            saw_period = true;
            pos += 1;
            continue;
        }
        break;
    }
    if !saw_period || column_path.len() < 2 {
        return None;
    }

    let path_start_idx = significant[path_start_pos].0;
    let path_end_idx = significant[pos - 1].0;
    let quoted_path = column_path.join(".");
    let mut rewritten = String::new();
    for (idx, token) in tokens.iter().enumerate() {
        if idx == path_start_idx {
            rewritten.push_str(&Token::make_word(&quoted_path, Some('"')).to_string());
        } else if idx > path_start_idx && idx <= path_end_idx {
            continue;
        } else {
            rewritten.push_str(&token.to_string());
        }
    }

    Some(NestedDropColumnRewrite {
        sql: rewritten,
        column_path,
    })
}

async fn ducklake_alter_drop_column_dataframe_with_path(
    ctx: &SessionContext,
    statement: &DFStatement,
    column_path: Option<Vec<String>>,
) -> Result<Option<DataFrame>> {
    let DFStatement::Statement(statement) = statement else {
        return Ok(None);
    };
    let SQLStatement::AlterTable(alter) = statement.as_ref() else {
        return Ok(None);
    };
    let [operation] = alter.operations.as_slice() else {
        return Ok(None);
    };
    let AlterTableOperation::DropColumn {
        column_names,
        if_exists,
        drop_behavior,
        ..
    } = operation
    else {
        return Ok(None);
    };
    if column_names.len() != 1 {
        return Err(DataFusionError::NotImplemented(
            "DuckLake DROP COLUMN with multiple columns is not supported".into(),
        ));
    }
    if drop_behavior.is_some() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake DROP COLUMN CASCADE/RESTRICT is not supported".into(),
        ));
    }
    if alter.if_exists || alter.only || alter.location.is_some() || alter.on_cluster.is_some() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake ALTER TABLE DROP COLUMN with ALTER TABLE modifiers is not supported".into(),
        ));
    }
    if alter.table_type.is_some() {
        return Ok(None);
    }
    let table_ref = object_name_to_table_reference(&alter.name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake ALTER TABLE expects a one-, two-, or three-part table name, got {}",
            alter.name
        ))
    })?;
    let provider = match ctx.table_provider(table_ref.clone()).await {
        Ok(provider) => provider,
        Err(_) => return Ok(None),
    };
    let column_path = column_path.unwrap_or_else(|| vec![column_names[0].value.clone()]);
    if *if_exists
        && ducklake_provider_has_column_path(provider.as_ref(), &column_path) == Some(false)
    {
        return Ok(Some(empty_dataframe(ctx)));
    }
    if let Some(refreshed) = drop_ducklake_provider_column(provider.as_ref(), &column_path).await? {
        if refresh_catalog_backed_ducklake_table(ctx, &table_ref).await? {
            return Ok(Some(empty_dataframe(ctx)));
        }
        ctx.deregister_table(table_ref.clone())?;
        ctx.register_table(table_ref, refreshed)?;
        return Ok(Some(empty_dataframe(ctx)));
    }
    Ok(None)
}

async fn refresh_catalog_backed_ducklake_table(
    ctx: &SessionContext,
    table_ref: &TableReference,
) -> Result<bool> {
    let TableReference::Full { catalog, .. } = table_ref else {
        return Ok(false);
    };

    #[cfg(not(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )))]
    {
        let _ = ctx;
        let _ = catalog;
        Ok(false)
    }

    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]
    {
        let Some(catalog_provider) = ctx.catalog(catalog.as_ref()) else {
            return Ok(false);
        };

        #[cfg(feature = "sqlite")]
        if let Some(ducklake) = catalog_provider.downcast_ref::<DuckLakeCatalog<SqliteCatalog>>() {
            ducklake.refresh().await?;
            return Ok(true);
        }

        #[cfg(feature = "duckdb")]
        if let Some(ducklake) = catalog_provider
            .downcast_ref::<DuckLakeCatalog<ducklake_storage::duckdb_file::DuckDbCatalog>>()
        {
            ducklake.refresh().await?;
            return Ok(true);
        }

        #[cfg(feature = "postgres")]
        if let Some(ducklake) = catalog_provider
            .downcast_ref::<DuckLakeCatalog<ducklake_storage::postgres::PostgresCatalog>>()
        {
            ducklake.refresh().await?;
            return Ok(true);
        }

        #[cfg(feature = "quack")]
        if let Some(ducklake) = catalog_provider
            .downcast_ref::<DuckLakeCatalog<ducklake_storage::quack::QuackCatalog>>()
        {
            ducklake.refresh().await?;
            return Ok(true);
        }

        Ok(false)
    }
}

async fn ducklake_drop_view_dataframe(
    ctx: &SessionContext,
    statement: &DFStatement,
) -> Result<Option<DataFrame>> {
    let DFStatement::Statement(statement) = statement else {
        return Ok(None);
    };
    let SQLStatement::Drop {
        object_type,
        if_exists,
        names,
        cascade,
        restrict: _,
        purge,
        temporary,
        table,
    } = statement.as_ref()
    else {
        return Ok(None);
    };
    if *object_type != ObjectType::View {
        return Ok(None);
    }
    if *cascade || *purge || *temporary || table.is_some() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake DROP VIEW with CASCADE, PURGE, TEMPORARY, or index-table syntax is not supported"
                .into(),
        ));
    }
    let [name] = names.as_slice() else {
        return Err(DataFusionError::NotImplemented(
            "DuckLake DROP VIEW supports exactly one view name".into(),
        ));
    };
    let table_ref = object_name_to_table_reference(name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake DROP VIEW expects a one-, two-, or three-part view name, got {name}"
        ))
    })?;
    let dropped = drop_registered_ducklake_view(ctx, table_ref, *if_exists).await?;
    if dropped {
        return Ok(Some(empty_dataframe(ctx)));
    }
    Ok(None)
}

async fn drop_registered_ducklake_view(
    ctx: &SessionContext,
    table_ref: TableReference,
    if_exists: bool,
) -> Result<bool> {
    #[cfg(not(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )))]
    {
        let _ = ctx;
        let _ = table_ref;
        let _ = if_exists;
        Ok(false)
    }

    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]
    {
        let TableReference::Full {
            catalog,
            schema,
            table,
        } = table_ref
        else {
            return Ok(false);
        };
        let Some(catalog_provider) = ctx.catalog(catalog.as_ref()) else {
            return Ok(false);
        };

        #[cfg(feature = "sqlite")]
        if let Some(ducklake) = catalog_provider.downcast_ref::<DuckLakeCatalog<SqliteCatalog>>() {
            return drop_ducklake_view_in_catalog(
                ducklake,
                schema.as_ref(),
                table.as_ref(),
                if_exists,
            )
            .await;
        }

        #[cfg(feature = "duckdb")]
        if let Some(ducklake) = catalog_provider
            .downcast_ref::<DuckLakeCatalog<ducklake_storage::duckdb_file::DuckDbCatalog>>()
        {
            return drop_ducklake_view_in_catalog(
                ducklake,
                schema.as_ref(),
                table.as_ref(),
                if_exists,
            )
            .await;
        }

        #[cfg(feature = "postgres")]
        if let Some(ducklake) = catalog_provider
            .downcast_ref::<DuckLakeCatalog<ducklake_storage::postgres::PostgresCatalog>>()
        {
            return drop_ducklake_view_in_catalog(
                ducklake,
                schema.as_ref(),
                table.as_ref(),
                if_exists,
            )
            .await;
        }

        #[cfg(feature = "quack")]
        if let Some(ducklake) = catalog_provider
            .downcast_ref::<DuckLakeCatalog<ducklake_storage::quack::QuackCatalog>>()
        {
            return drop_ducklake_view_in_catalog(
                ducklake,
                schema.as_ref(),
                table.as_ref(),
                if_exists,
            )
            .await;
        }

        Ok(false)
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn drop_ducklake_view_in_catalog<B>(
    catalog: &DuckLakeCatalog<B>,
    schema_name: &str,
    view_name: &str,
    if_exists: bool,
) -> Result<bool>
where
    B: CatalogBackend + 'static,
{
    match catalog
        .drop_view(schema_name, view_name, "datafusion drop view")
        .await
    {
        Ok(_) => Ok(true),
        Err(err) if if_exists && is_catalog_not_found(&err) => Ok(true),
        Err(err) => Err(err),
    }
}

async fn ducklake_alter_table_rename_dataframe(
    ctx: &SessionContext,
    statement: &DFStatement,
) -> Result<Option<DataFrame>> {
    let DFStatement::Statement(statement) = statement else {
        return Ok(None);
    };
    let SQLStatement::AlterTable(alter) = statement.as_ref() else {
        return Ok(None);
    };
    let [operation] = alter.operations.as_slice() else {
        return Ok(None);
    };
    let AlterTableOperation::RenameTable { table_name } = operation else {
        return Ok(None);
    };
    if alter.if_exists || alter.only || alter.location.is_some() || alter.on_cluster.is_some() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake ALTER TABLE RENAME with ALTER TABLE modifiers is not supported".into(),
        ));
    }
    if alter.table_type.is_some() {
        return Ok(None);
    }
    let table_ref = object_name_to_table_reference(&alter.name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake ALTER TABLE RENAME expects a one-, two-, or three-part table name, got {}",
            alter.name
        ))
    })?;
    let target = rename_table_target(table_name)?;
    let provider = match ctx.table_provider(table_ref).await {
        Ok(provider) => provider,
        Err(_) => return Ok(None),
    };
    if alter_ducklake_provider_table_rename(
        provider.as_ref(),
        target.schema_name.as_deref(),
        &target.table_name,
    )
    .await?
    {
        refresh_registered_ducklake_catalogs(ctx).await?;
        return Ok(Some(empty_dataframe(ctx)));
    }
    Ok(None)
}

struct DuckLakeRenameTableTarget {
    schema_name: Option<String>,
    table_name: String,
}

fn rename_table_target(target: &RenameTableNameKind) -> Result<DuckLakeRenameTableTarget> {
    let name = match target {
        RenameTableNameKind::To(name) | RenameTableNameKind::As(name) => name,
    };
    let parts = object_name_ident_values(name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake ALTER TABLE RENAME expects a SQL identifier target, got {name}"
        ))
    })?;
    match parts.as_slice() {
        [table] => Ok(DuckLakeRenameTableTarget {
            schema_name: None,
            table_name: table.clone(),
        }),
        [schema, table] => Ok(DuckLakeRenameTableTarget {
            schema_name: Some(schema.clone()),
            table_name: table.clone(),
        }),
        _ => Err(DataFusionError::NotImplemented(
            "DuckLake ALTER TABLE RENAME to a target catalog is not supported".into(),
        )),
    }
}

#[cfg(feature = "sqlite")]
struct DuckLakeViewCommentTarget {
    catalog_name: String,
    schema_name: String,
    view_name: String,
    /// The commented column, or `None` for a comment on the view itself.
    column_name: Option<String>,
    comment: Option<String>,
}

/// Whether the catalog's schema has a view of this name at the latest snapshot.
#[cfg(feature = "sqlite")]
async fn ducklake_schema_has_view(
    catalog: &DuckLakeCatalog<SqliteCatalog>,
    schema_name: &str,
    view_name: &str,
) -> Result<bool> {
    let backend = catalog.backend_dyn();
    let latest = current_snapshot_id(backend.as_ref())
        .await
        .map_err(ducklake_storage_to_df_err)?;
    let schemas = backend
        .schemas_at(latest)
        .await
        .map_err(ducklake_storage_to_df_err)?;
    let Some(schema) = schemas
        .iter()
        .find(|schema| schema.schema_name.eq_ignore_ascii_case(schema_name))
    else {
        return Ok(false);
    };
    Ok(backend
        .views_at(schema.schema_id, latest)
        .await
        .map_err(ducklake_storage_to_df_err)?
        .iter()
        .any(|view| view.view_name.eq_ignore_ascii_case(view_name)))
}

#[cfg(feature = "sqlite")]
async fn ducklake_comment_on_view_dataframe_for_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Some(statement) = ducklake_comment_on_view_statement(sql) else {
        return Ok(None);
    };
    let statement = DFStatement::Statement(Box::new(statement));
    ducklake_comment_on_view_dataframe(ctx, &statement).await
}

#[cfg(feature = "sqlite")]
fn ducklake_comment_on_view_statement(sql: &str) -> Option<SQLStatement> {
    let mut statements = Parser::parse_sql(&PostgreSqlDialect {}, sql).ok()?;
    if statements.len() != 1 {
        return None;
    }
    let statement = statements.remove(0);
    if matches!(
        statement,
        SQLStatement::Comment {
            object_type: CommentObject::View | CommentObject::Column,
            ..
        }
    ) {
        Some(statement)
    } else {
        None
    }
}

#[cfg(feature = "sqlite")]
async fn ducklake_comment_on_view_dataframe(
    ctx: &SessionContext,
    statement: &DFStatement,
) -> Result<Option<DataFrame>> {
    let DFStatement::Statement(statement) = statement else {
        return Ok(None);
    };
    let Some(target) = ducklake_view_comment_target(ctx, statement.as_ref())? else {
        return Ok(None);
    };
    let Some(catalog) = ctx.catalog(&target.catalog_name) else {
        return Ok(None);
    };
    let Some(ducklake) = catalog.downcast_ref::<DuckLakeCatalog<SqliteCatalog>>() else {
        return Ok(None);
    };
    let sqlite = SqliteCatalog::new(ducklake.sqlite_catalog_path());
    match target.column_name {
        Some(column_name) => {
            // Only views are handled here: a column of a table is left to
            // the statement's regular path.
            let Some(schema) = catalog.schema(&target.schema_name) else {
                return Ok(None);
            };
            if !ducklake_schema_has_view(ducklake, &target.schema_name, &target.view_name).await? {
                return Ok(None);
            }
            let Some(view) = schema.table(&target.view_name).await? else {
                return Ok(None);
            };
            let view_schema = view.schema();
            let column_name = view_schema
                .fields()
                .iter()
                .map(|field| field.name())
                .find(|name| name.eq_ignore_ascii_case(&column_name))
                .ok_or_else(|| {
                    DataFusionError::Plan(format!(
                        "DuckLake view {}.{} does not have a column named {column_name}",
                        target.schema_name, target.view_name
                    ))
                })?
                .clone();
            sqlite
                .commit_view_column_comment(
                    target.schema_name,
                    target.view_name,
                    column_name,
                    target.comment,
                    "COMMENT ON COLUMN",
                )
                .await
                .map_err(ducklake_storage_to_df_err)?;
        }
        None => {
            sqlite
                .commit_view_comment(
                    target.schema_name,
                    target.view_name,
                    target.comment,
                    "COMMENT ON VIEW",
                )
                .await
                .map_err(ducklake_storage_to_df_err)?;
        }
    }
    ducklake.refresh().await?;
    Ok(Some(empty_dataframe(ctx)))
}

#[cfg(feature = "sqlite")]
fn ducklake_view_comment_target(
    ctx: &SessionContext,
    statement: &SQLStatement,
) -> Result<Option<DuckLakeViewCommentTarget>> {
    let SQLStatement::Comment {
        object_type,
        object_name,
        comment,
        if_exists,
    } = statement
    else {
        return Ok(None);
    };
    let on_column = matches!(object_type, CommentObject::Column);
    if !on_column && !matches!(object_type, CommentObject::View) {
        return Ok(None);
    }
    if *if_exists {
        return Err(DataFusionError::NotImplemented(
            "DuckLake COMMENT ON VIEW IF EXISTS is not supported".into(),
        ));
    }
    let mut parts = object_name_ident_values(object_name).ok_or_else(|| {
        DataFusionError::Plan(format!(
            "DuckLake COMMENT ON VIEW expects a SQL identifier view name, got {object_name}"
        ))
    })?;
    // A column is named after its view.
    let column_name = if on_column {
        if parts.len() < 2 {
            return Ok(None);
        }
        parts.pop()
    } else {
        None
    };
    let (registered_catalog, _) = sqlite_ducklake_catalog(ctx)?;
    let (catalog_name, schema_name, view_name) = match parts.as_slice() {
        [view] => (registered_catalog, "main".to_string(), view.clone()),
        [first, second] if first.eq_ignore_ascii_case(&registered_catalog) => {
            (registered_catalog, "main".to_string(), second.clone())
        }
        [schema, view] => (registered_catalog, schema.clone(), view.clone()),
        [catalog, schema, view] => (catalog.clone(), schema.clone(), view.clone()),
        _ => {
            return Err(DataFusionError::Plan(format!(
                "DuckLake COMMENT ON VIEW expects a one-, two-, or three-part view name, got {object_name}"
            )));
        }
    };
    Ok(Some(DuckLakeViewCommentTarget {
        catalog_name,
        schema_name,
        view_name,
        column_name,
        comment: comment.clone(),
    }))
}

fn ducklake_add_column_spec(column_def: &ColumnDef) -> Result<DuckLakeAddColumnSpec> {
    let column_type = ducklake_type_from_sql_type(&column_def.data_type)?;
    let mut nulls_allowed = true;
    let mut default_value = None;
    let mut saw_explicit_default = false;
    for option in &column_def.options {
        match &option.option {
            ColumnOption::Null => nulls_allowed = true,
            ColumnOption::NotNull => nulls_allowed = false,
            ColumnOption::Default(expr) => {
                if saw_explicit_default {
                    return Err(DataFusionError::Plan(format!(
                        "DuckLake ADD COLUMN {} has more than one DEFAULT clause",
                        column_def.name
                    )));
                }
                saw_explicit_default = true;
                default_value = Some(ducklake_default_literal(expr)?);
            }
            ColumnOption::Generated { .. } => {
                return Err(DataFusionError::NotImplemented(
                    "DuckLake ADD COLUMN generated columns are not supported".into(),
                ));
            }
            ColumnOption::Unique { .. }
            | ColumnOption::ForeignKey { .. }
            | ColumnOption::Check(_) => {
                return Err(DataFusionError::NotImplemented(
                    "DuckLake ADD COLUMN constraints are not supported".into(),
                ));
            }
            ColumnOption::Comment(_) => {}
            other => {
                return Err(DataFusionError::NotImplemented(format!(
                    "DuckLake ADD COLUMN option {other:?} is not supported"
                )));
            }
        }
    }
    let default_value = default_value.unwrap_or_else(|| "NULL".to_string());
    if !nulls_allowed && default_value.eq_ignore_ascii_case("NULL") {
        return Err(DataFusionError::Plan(format!(
            "DuckLake ADD COLUMN {} NOT NULL requires a non-NULL DEFAULT",
            column_def.name
        )));
    }
    let initial_default = if saw_explicit_default {
        Some(default_value.clone())
    } else {
        None
    };
    Ok(DuckLakeAddColumnSpec {
        column_name: column_def.name.value.clone(),
        column_path: vec![column_def.name.value.clone()],
        column_type,
        initial_default,
        default_value: Some(default_value),
        nulls_allowed,
        default_value_type: Some("literal".to_string()),
        default_value_dialect: Some("duckdb".to_string()),
    })
}

fn ducklake_column_default_spec(expr: &SQLExpr) -> Result<DuckLakeColumnDefaultSpec> {
    if ducklake_default_expr_has_subquery(expr) {
        return Err(DataFusionError::NotImplemented(
            "DuckLake ALTER COLUMN SET DEFAULT expressions with subqueries are not supported"
                .into(),
        ));
    }
    match ducklake_default_literal(expr) {
        Ok(value) => Ok(DuckLakeColumnDefaultSpec {
            default_value: Some(value),
            default_value_type: Some("literal".to_string()),
            default_value_dialect: Some("duckdb".to_string()),
        }),
        Err(DataFusionError::NotImplemented(_)) => Ok(DuckLakeColumnDefaultSpec {
            default_value: Some(expr.to_string()),
            default_value_type: Some("expression".to_string()),
            default_value_dialect: Some("duckdb".to_string()),
        }),
        Err(err) => Err(err),
    }
}

fn ducklake_default_expr_has_subquery(expr: &SQLExpr) -> bool {
    match expr {
        SQLExpr::Subquery(_)
        | SQLExpr::InSubquery { .. }
        | SQLExpr::Exists { .. }
        | SQLExpr::AnyOp { .. }
        | SQLExpr::AllOp { .. } => true,
        SQLExpr::Nested(expr)
        | SQLExpr::UnaryOp { expr, .. }
        | SQLExpr::Cast { expr, .. }
        | SQLExpr::AtTimeZone {
            timestamp: expr, ..
        } => ducklake_default_expr_has_subquery(expr),
        SQLExpr::BinaryOp { left, right, .. }
        | SQLExpr::IsDistinctFrom(left, right)
        | SQLExpr::IsNotDistinctFrom(left, right) => {
            ducklake_default_expr_has_subquery(left) || ducklake_default_expr_has_subquery(right)
        }
        SQLExpr::Between {
            expr, low, high, ..
        } => {
            ducklake_default_expr_has_subquery(expr)
                || ducklake_default_expr_has_subquery(low)
                || ducklake_default_expr_has_subquery(high)
        }
        _ => false,
    }
}

fn ducklake_default_literal(expr: &SQLExpr) -> Result<String> {
    match expr {
        SQLExpr::Value(value) => ducklake_default_value_literal(&value.value),
        SQLExpr::TypedString(typed) => ducklake_default_value_literal(&typed.value.value),
        SQLExpr::Nested(expr) => ducklake_default_literal(expr),
        SQLExpr::UnaryOp {
            op: UnaryOperator::Plus,
            expr,
        } => ducklake_default_literal(expr),
        SQLExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => {
            let value = ducklake_default_literal(expr)?;
            if value.starts_with('-') {
                Ok(value)
            } else {
                Ok(format!("-{value}"))
            }
        }
        _ => Err(DataFusionError::NotImplemented(format!(
            "DuckLake ADD COLUMN DEFAULT expression {expr} is not supported"
        ))),
    }
}

fn ducklake_default_value_literal(value: &Value) -> Result<String> {
    match value {
        Value::Number(value, _) => Ok(value.to_string()),
        Value::SingleQuotedString(value)
        | Value::TripleSingleQuotedString(value)
        | Value::EscapedStringLiteral(value)
        | Value::UnicodeStringLiteral(value)
        | Value::SingleQuotedRawStringLiteral(value)
        | Value::DoubleQuotedRawStringLiteral(value)
        | Value::TripleSingleQuotedRawStringLiteral(value)
        | Value::TripleDoubleQuotedRawStringLiteral(value)
        | Value::NationalStringLiteral(value)
        | Value::HexStringLiteral(value)
        | Value::DoubleQuotedString(value)
        | Value::SingleQuotedByteStringLiteral(value)
        | Value::DoubleQuotedByteStringLiteral(value)
        | Value::TripleSingleQuotedByteStringLiteral(value)
        | Value::TripleDoubleQuotedByteStringLiteral(value)
        | Value::TripleDoubleQuotedString(value) => Ok(value.clone()),
        Value::QuoteDelimitedStringLiteral(value)
        | Value::NationalQuoteDelimitedStringLiteral(value) => Ok(value.value.clone()),
        Value::Boolean(value) => Ok(value.to_string()),
        Value::Null => Ok("NULL".to_string()),
        Value::DollarQuotedString(value) => Ok(value.value.clone()),
        Value::Placeholder(_) => Err(DataFusionError::NotImplemented(
            "DuckLake ADD COLUMN DEFAULT placeholders are not supported".into(),
        )),
    }
}

fn ducklake_type_from_sql_type(data_type: &SQLDataType) -> Result<String> {
    let ty = match data_type {
        SQLDataType::Bool | SQLDataType::Boolean => "boolean",
        SQLDataType::TinyInt(_) => "int8",
        SQLDataType::SmallInt(_) | SQLDataType::Int2(_) | SQLDataType::Int16 => "int16",
        SQLDataType::Integer(_)
        | SQLDataType::Int(_)
        | SQLDataType::Int4(_)
        | SQLDataType::Int32 => "int32",
        SQLDataType::BigInt(_) | SQLDataType::Int8(_) | SQLDataType::Int64 => "int64",
        SQLDataType::HugeInt | SQLDataType::Int128 => "int128",
        SQLDataType::UTinyInt | SQLDataType::UInt8 | SQLDataType::TinyIntUnsigned(_) => "uint8",
        SQLDataType::USmallInt
        | SQLDataType::UInt16
        | SQLDataType::SmallIntUnsigned(_)
        | SQLDataType::Int2Unsigned(_) => "uint16",
        SQLDataType::IntegerUnsigned(_)
        | SQLDataType::IntUnsigned(_)
        | SQLDataType::Int4Unsigned(_)
        | SQLDataType::UInt32 => "uint32",
        SQLDataType::UBigInt
        | SQLDataType::BigIntUnsigned(_)
        | SQLDataType::Int8Unsigned(_)
        | SQLDataType::UInt64 => "uint64",
        SQLDataType::UHugeInt | SQLDataType::UInt128 => "uint128",
        SQLDataType::Float(_) | SQLDataType::Float4 | SQLDataType::Float32 | SQLDataType::Real => {
            "float32"
        }
        SQLDataType::Double(_)
        | SQLDataType::DoublePrecision
        | SQLDataType::Float8
        | SQLDataType::Float64 => "float64",
        SQLDataType::Decimal(info) | SQLDataType::Numeric(info) | SQLDataType::Dec(info) => {
            return ducklake_decimal_type(info);
        }
        SQLDataType::Date | SQLDataType::Date32 => "date",
        SQLDataType::Time(_, TimezoneInfo::Tz | TimezoneInfo::WithTimeZone) => "timetz",
        SQLDataType::Time(Some(9), TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => "time_ns",
        SQLDataType::Time(_, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => "time",
        SQLDataType::Timestamp(_, TimezoneInfo::Tz | TimezoneInfo::WithTimeZone) => "timestamptz",
        SQLDataType::Timestamp(Some(0), TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => {
            "timestamp_s"
        }
        SQLDataType::Timestamp(Some(3), TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => {
            "timestamp_ms"
        }
        SQLDataType::Timestamp(Some(9), TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => {
            "timestamp_ns"
        }
        SQLDataType::Timestamp(_, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone)
        | SQLDataType::TimestampNtz(_)
        | SQLDataType::Datetime(_) => "timestamp",
        SQLDataType::Interval { .. } => "interval",
        SQLDataType::Varchar(_)
        | SQLDataType::Nvarchar(_)
        | SQLDataType::Character(_)
        | SQLDataType::Char(_)
        | SQLDataType::CharacterVarying(_)
        | SQLDataType::CharVarying(_)
        | SQLDataType::Text
        | SQLDataType::String(_)
        | SQLDataType::Clob(_)
        | SQLDataType::CharacterLargeObject(_)
        | SQLDataType::CharLargeObject(_) => "varchar",
        SQLDataType::Binary(_)
        | SQLDataType::Varbinary(_)
        | SQLDataType::Blob(_)
        | SQLDataType::TinyBlob
        | SQLDataType::MediumBlob
        | SQLDataType::LongBlob
        | SQLDataType::Bytes(_)
        | SQLDataType::Bytea => "blob",
        SQLDataType::Uuid => "uuid",
        SQLDataType::JSON | SQLDataType::JSONB => "json",
        SQLDataType::Custom(name, _) => return ducklake_type_from_custom_sql_type(name),
        SQLDataType::Nullable(inner) => return ducklake_type_from_sql_type(inner),
        _ => {
            return Err(DataFusionError::NotImplemented(format!(
                "DuckLake ADD COLUMN type {data_type} is not supported"
            )));
        }
    };
    Ok(ty.to_string())
}

fn ducklake_column_type_tree_from_sql_type(data_type: &SQLDataType) -> Result<ColumnTypeTree> {
    match data_type {
        SQLDataType::Struct(fields, _) => {
            let mut children = Vec::with_capacity(fields.len());
            let mut names = HashSet::with_capacity(fields.len());
            for field in fields {
                let name = field.field_name.as_ref().ok_or_else(|| {
                    DataFusionError::Plan("DuckLake STRUCT fields must be named".into())
                })?;
                if !names.insert(name.value.to_ascii_lowercase()) {
                    return Err(DataFusionError::Plan(format!(
                        "DuckLake STRUCT field {} is duplicated",
                        name.value
                    )));
                }
                let mut child = ducklake_column_type_tree_from_sql_type(&field.field_type)?;
                child.column_name = name.value.clone();
                children.push(child);
            }
            Ok(ColumnTypeTree {
                column_name: String::new(),
                column_type: "struct".to_string(),
                nulls_allowed: true,
                children,
            })
        }
        SQLDataType::Array(elem) => {
            let element_type = match elem {
                ArrayElemTypeDef::None => {
                    return Err(DataFusionError::NotImplemented(
                        "DuckLake ARRAY without an element type is not supported".into(),
                    ));
                }
                ArrayElemTypeDef::AngleBracket(inner)
                | ArrayElemTypeDef::SquareBracket(inner, _)
                | ArrayElemTypeDef::Qualified(inner, _)
                | ArrayElemTypeDef::Parenthesis(inner) => inner.as_ref(),
            };
            let mut child = ducklake_column_type_tree_from_sql_type(element_type)?;
            child.column_name = "element".to_string();
            Ok(ColumnTypeTree {
                column_name: String::new(),
                column_type: "list".to_string(),
                nulls_allowed: true,
                children: vec![child],
            })
        }
        SQLDataType::Map(key, value, _) => {
            let mut key = ducklake_column_type_tree_from_sql_type(key)?;
            key.column_name = "key".to_string();
            let mut value = ducklake_column_type_tree_from_sql_type(value)?;
            value.column_name = "value".to_string();
            Ok(ColumnTypeTree {
                column_name: String::new(),
                column_type: "map".to_string(),
                nulls_allowed: true,
                children: vec![key, value],
            })
        }
        SQLDataType::Nullable(inner) => ducklake_column_type_tree_from_sql_type(inner),
        _ => Ok(ColumnTypeTree {
            column_name: String::new(),
            column_type: ducklake_type_from_sql_type(data_type)?,
            nulls_allowed: true,
            children: Vec::new(),
        }),
    }
}

fn ducklake_decimal_type(info: &ExactNumberInfo) -> Result<String> {
    match info {
        ExactNumberInfo::PrecisionAndScale(width, scale) => {
            let width = u8::try_from(*width).map_err(|_| {
                DataFusionError::Plan(format!(
                    "DuckLake DECIMAL precision {width} is out of range"
                ))
            })?;
            let scale = u8::try_from(*scale).map_err(|_| {
                DataFusionError::Plan(format!("DuckLake DECIMAL scale {scale} is out of range"))
            })?;
            if scale > width {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake DECIMAL({width},{scale}) has scale greater than precision"
                )));
            }
            Ok(format!("decimal({width},{scale})"))
        }
        ExactNumberInfo::Precision(width) => {
            let width = u8::try_from(*width).map_err(|_| {
                DataFusionError::Plan(format!(
                    "DuckLake DECIMAL precision {width} is out of range"
                ))
            })?;
            Ok(format!("decimal({width},0)"))
        }
        ExactNumberInfo::None => Err(DataFusionError::NotImplemented(
            "DuckLake ADD COLUMN DECIMAL without explicit precision is not supported".into(),
        )),
    }
}

fn ducklake_type_from_custom_sql_type(name: &ObjectName) -> Result<String> {
    let raw = name.to_string();
    let upper = raw.trim_matches('"').to_ascii_uppercase();
    let ty = match upper.as_str() {
        "UINTEGER" | "UINT" | "UINT32" => "uint32",
        "TIMESTAMP_S" => "timestamp_s",
        "TIMESTAMP_MS" => "timestamp_ms",
        "TIMESTAMP_NS" => "timestamp_ns",
        "TIMESTAMP_US" => "timestamp",
        "TIMESTAMPTZ" => "timestamptz",
        "TIMESTAMPTZ_NS" => "timestamptz_ns",
        "NULL" => "null",
        "TIMETZ" => "timetz",
        "HUGEINT" => "int128",
        "UHUGEINT" => "uint128",
        "UTINYINT" => "uint8",
        "USMALLINT" => "uint16",
        "UBIGINT" => "uint64",
        "UUID" => "uuid",
        "JSON" => "json",
        "BLOB" => "blob",
        "VARCHAR" | "TEXT" => "varchar",
        "VARIANT" => "variant",
        _ => {
            return Err(DataFusionError::NotImplemented(format!(
                "DuckLake ADD COLUMN custom type {raw} is not supported"
            )));
        }
    };
    Ok(ty.to_string())
}

fn ducklake_provider_has_column_path(
    provider: &dyn TableProvider,
    column_path: &[String],
) -> Option<bool> {
    #[cfg(feature = "sqlite")]
    if provider
        .downcast_ref::<DuckLakeTable<ducklake_storage::sqlite::SqliteCatalog>>()
        .is_some()
    {
        return Some(provider_schema_has_column_path(provider, column_path));
    }

    #[cfg(feature = "duckdb")]
    if provider
        .downcast_ref::<DuckLakeTable<ducklake_storage::duckdb_file::DuckDbCatalog>>()
        .is_some()
    {
        return Some(provider_schema_has_column_path(provider, column_path));
    }

    #[cfg(feature = "postgres")]
    if provider
        .downcast_ref::<DuckLakeTable<ducklake_storage::postgres::PostgresCatalog>>()
        .is_some()
    {
        return Some(provider_schema_has_column_path(provider, column_path));
    }

    #[cfg(feature = "quack")]
    if provider
        .downcast_ref::<DuckLakeTable<ducklake_storage::quack::QuackCatalog>>()
        .is_some()
    {
        return Some(provider_schema_has_column_path(provider, column_path));
    }

    #[cfg(not(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )))]
    let _ = (provider, column_path);

    None
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn provider_schema_has_column_path(provider: &dyn TableProvider, column_path: &[String]) -> bool {
    let Some((first, rest)) = column_path.split_first() else {
        return false;
    };
    let schema = provider.schema();
    let Some(mut field) = schema
        .fields()
        .iter()
        .find(|field| field.name().eq_ignore_ascii_case(first))
    else {
        return false;
    };
    for segment in rest {
        let datafusion::arrow::datatypes::DataType::Struct(fields) = field.data_type() else {
            return false;
        };
        let Some(child) = fields
            .iter()
            .find(|field| field.name().eq_ignore_ascii_case(segment))
        else {
            return false;
        };
        field = child;
    }
    true
}

async fn alter_ducklake_provider_add_column(
    provider: &dyn TableProvider,
    spec: DuckLakeAddColumnSpec,
) -> Result<Option<Arc<dyn TableProvider>>> {
    #[cfg(feature = "sqlite")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::sqlite::SqliteCatalog>>()
    {
        return Ok(Some(table.alter_add_column_and_refresh(spec).await?));
    }

    #[cfg(feature = "duckdb")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::duckdb_file::DuckDbCatalog>>()
    {
        return Ok(Some(table.alter_add_column_and_refresh(spec).await?));
    }

    #[cfg(feature = "postgres")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::postgres::PostgresCatalog>>()
    {
        return Ok(Some(table.alter_add_column_and_refresh(spec).await?));
    }

    #[cfg(feature = "quack")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::quack::QuackCatalog>>()
    {
        return Ok(Some(table.alter_add_column_and_refresh(spec).await?));
    }

    #[cfg(not(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )))]
    let _ = (provider, spec);

    Ok(None)
}

async fn drop_ducklake_provider_column(
    provider: &dyn TableProvider,
    column_path: &[String],
) -> Result<Option<Arc<dyn TableProvider>>> {
    #[cfg(feature = "sqlite")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::sqlite::SqliteCatalog>>()
    {
        return Ok(Some(table.drop_column_path_and_refresh(column_path).await?));
    }

    #[cfg(feature = "duckdb")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::duckdb_file::DuckDbCatalog>>()
    {
        return Ok(Some(table.drop_column_path_and_refresh(column_path).await?));
    }

    #[cfg(feature = "postgres")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::postgres::PostgresCatalog>>()
    {
        return Ok(Some(table.drop_column_path_and_refresh(column_path).await?));
    }

    #[cfg(feature = "quack")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::quack::QuackCatalog>>()
    {
        return Ok(Some(table.drop_column_path_and_refresh(column_path).await?));
    }

    #[cfg(not(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )))]
    let _ = (provider, column_path);

    Ok(None)
}

async fn alter_ducklake_provider_table_rename(
    provider: &dyn TableProvider,
    new_schema_name: Option<&str>,
    new_table_name: &str,
) -> Result<bool> {
    #[cfg(feature = "sqlite")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::sqlite::SqliteCatalog>>()
    {
        table.rename_table(new_schema_name, new_table_name).await?;
        return Ok(true);
    }

    #[cfg(feature = "duckdb")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::duckdb_file::DuckDbCatalog>>()
    {
        table.rename_table(new_schema_name, new_table_name).await?;
        return Ok(true);
    }

    #[cfg(feature = "postgres")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::postgres::PostgresCatalog>>()
    {
        table.rename_table(new_schema_name, new_table_name).await?;
        return Ok(true);
    }

    #[cfg(feature = "quack")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::quack::QuackCatalog>>()
    {
        table.rename_table(new_schema_name, new_table_name).await?;
        return Ok(true);
    }

    #[cfg(not(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )))]
    let _ = (provider, new_schema_name, new_table_name);

    Ok(false)
}

async fn alter_ducklake_provider_column_nullability(
    provider: &dyn TableProvider,
    column_path: &[String],
    nulls_allowed: bool,
) -> Result<bool> {
    #[cfg(feature = "sqlite")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::sqlite::SqliteCatalog>>()
    {
        table
            .alter_column_nullability_path(column_path, nulls_allowed)
            .await?;
        return Ok(true);
    }

    #[cfg(feature = "duckdb")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::duckdb_file::DuckDbCatalog>>()
    {
        table
            .alter_column_nullability_path(column_path, nulls_allowed)
            .await?;
        return Ok(true);
    }

    #[cfg(feature = "postgres")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::postgres::PostgresCatalog>>()
    {
        table
            .alter_column_nullability_path(column_path, nulls_allowed)
            .await?;
        return Ok(true);
    }

    #[cfg(feature = "quack")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::quack::QuackCatalog>>()
    {
        table
            .alter_column_nullability_path(column_path, nulls_allowed)
            .await?;
        return Ok(true);
    }

    #[cfg(not(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )))]
    let _ = (provider, column_path, nulls_allowed);

    Ok(false)
}

async fn alter_ducklake_provider_column_default(
    provider: &dyn TableProvider,
    column_path: &[String],
    spec: DuckLakeColumnDefaultSpec,
) -> Result<Option<Arc<dyn TableProvider>>> {
    #[cfg(feature = "sqlite")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::sqlite::SqliteCatalog>>()
    {
        return Ok(Some(
            table
                .alter_column_default_path_and_refresh(column_path, spec)
                .await?,
        ));
    }

    #[cfg(feature = "duckdb")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::duckdb_file::DuckDbCatalog>>()
    {
        return Ok(Some(
            table
                .alter_column_default_path_and_refresh(column_path, spec)
                .await?,
        ));
    }

    #[cfg(feature = "postgres")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::postgres::PostgresCatalog>>()
    {
        return Ok(Some(
            table
                .alter_column_default_path_and_refresh(column_path, spec)
                .await?,
        ));
    }

    #[cfg(feature = "quack")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::quack::QuackCatalog>>()
    {
        return Ok(Some(
            table
                .alter_column_default_path_and_refresh(column_path, spec)
                .await?,
        ));
    }

    #[cfg(not(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )))]
    let _ = (provider, column_path, spec);

    Ok(None)
}

async fn alter_ducklake_provider_column_type(
    provider: &dyn TableProvider,
    column_path: &[String],
    new_column_type: String,
) -> Result<Option<Arc<dyn TableProvider>>> {
    #[cfg(feature = "sqlite")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::sqlite::SqliteCatalog>>()
    {
        return Ok(Some(
            table
                .alter_column_type_path_and_refresh(column_path, new_column_type)
                .await?,
        ));
    }

    #[cfg(feature = "duckdb")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::duckdb_file::DuckDbCatalog>>()
    {
        return Ok(Some(
            table
                .alter_column_type_path_and_refresh(column_path, new_column_type)
                .await?,
        ));
    }

    #[cfg(feature = "postgres")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::postgres::PostgresCatalog>>()
    {
        return Ok(Some(
            table
                .alter_column_type_path_and_refresh(column_path, new_column_type)
                .await?,
        ));
    }

    #[cfg(feature = "quack")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::quack::QuackCatalog>>()
    {
        return Ok(Some(
            table
                .alter_column_type_path_and_refresh(column_path, new_column_type)
                .await?,
        ));
    }

    #[cfg(not(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )))]
    let _ = (provider, column_path, new_column_type);

    Ok(None)
}

async fn alter_ducklake_provider_column_type_tree(
    provider: &dyn TableProvider,
    column_path: &[String],
    replacement: ColumnTypeTree,
) -> Result<Option<Arc<dyn TableProvider>>> {
    #[cfg(feature = "sqlite")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::sqlite::SqliteCatalog>>()
    {
        return Ok(Some(
            table
                .alter_column_type_tree_path_and_refresh(column_path, replacement)
                .await?,
        ));
    }

    #[cfg(feature = "duckdb")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::duckdb_file::DuckDbCatalog>>()
    {
        return Ok(Some(
            table
                .alter_column_type_tree_path_and_refresh(column_path, replacement)
                .await?,
        ));
    }

    #[cfg(feature = "postgres")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::postgres::PostgresCatalog>>()
    {
        return Ok(Some(
            table
                .alter_column_type_tree_path_and_refresh(column_path, replacement)
                .await?,
        ));
    }

    #[cfg(feature = "quack")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::quack::QuackCatalog>>()
    {
        return Ok(Some(
            table
                .alter_column_type_tree_path_and_refresh(column_path, replacement)
                .await?,
        ));
    }

    #[cfg(not(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )))]
    let _ = (provider, column_path, replacement);

    Ok(None)
}

async fn rename_ducklake_provider_column(
    provider: &dyn TableProvider,
    old_column_path: &[String],
    new_column_name: &str,
) -> Result<Option<Arc<dyn TableProvider>>> {
    #[cfg(feature = "sqlite")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::sqlite::SqliteCatalog>>()
    {
        return Ok(Some(
            table
                .rename_column_path_and_refresh(old_column_path, new_column_name)
                .await?,
        ));
    }

    #[cfg(feature = "duckdb")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::duckdb_file::DuckDbCatalog>>()
    {
        return Ok(Some(
            table
                .rename_column_path_and_refresh(old_column_path, new_column_name)
                .await?,
        ));
    }

    #[cfg(feature = "postgres")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::postgres::PostgresCatalog>>()
    {
        return Ok(Some(
            table
                .rename_column_path_and_refresh(old_column_path, new_column_name)
                .await?,
        ));
    }

    #[cfg(feature = "quack")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::quack::QuackCatalog>>()
    {
        return Ok(Some(
            table
                .rename_column_path_and_refresh(old_column_path, new_column_name)
                .await?,
        ));
    }

    #[cfg(not(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )))]
    let _ = (provider, old_column_path, new_column_name);

    Ok(None)
}

#[cfg(feature = "sqlite")]
async fn alter_ducklake_provider_column_nullability_existing_values_validated(
    provider: &dyn TableProvider,
    column_path: &[String],
    nulls_allowed: bool,
) -> Result<bool> {
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::sqlite::SqliteCatalog>>()
    {
        table
            .alter_column_nullability_path_existing_values_validated(column_path, nulls_allowed)
            .await?;
        return Ok(true);
    }

    Ok(false)
}
