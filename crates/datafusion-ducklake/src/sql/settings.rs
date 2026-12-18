enum DuckLakeSqlAction {
    SetConfig(String),
    ResetTargetFileSize,
    ResetMaxRetryCount,
    ResetDefaultDataInliningRowLimit,
    Delegate,
}

fn reject_generated_column_create_table(statement: &DFStatement) -> Result<()> {
    let DFStatement::Statement(statement) = statement else {
        return Ok(());
    };
    let SQLStatement::CreateTable(create_table) = statement.as_ref() else {
        return Ok(());
    };
    let has_generated_column = create_table.columns.iter().any(|column| {
        column
            .options
            .iter()
            .any(|option| matches!(option.option, ColumnOption::Generated { .. }))
    });
    if has_generated_column {
        return Err(DataFusionError::NotImplemented(
            "DuckLake generated columns are not supported".into(),
        ));
    }
    Ok(())
}

fn reject_unsupported_constraint_create_table(statement: &DFStatement) -> Result<()> {
    let DFStatement::Statement(statement) = statement else {
        return Ok(());
    };
    let SQLStatement::CreateTable(create_table) = statement.as_ref() else {
        return Ok(());
    };

    let has_unsupported_column_constraint = create_table.columns.iter().any(|column| {
        column.options.iter().any(|option| {
            matches!(
                option.option,
                ColumnOption::PrimaryKey(_)
                    | ColumnOption::Unique(_)
                    | ColumnOption::ForeignKey(_)
                    | ColumnOption::Check(_)
            )
        })
    });
    let has_unsupported_table_constraint = !create_table.constraints.is_empty();

    if has_unsupported_column_constraint || has_unsupported_table_constraint {
        return Err(DataFusionError::NotImplemented(
            "DuckLake primary key, unique, foreign key, and check constraints are not supported"
                .into(),
        ));
    }
    Ok(())
}

fn ducklake_setting_sql_action(statement: &DFStatement) -> Result<DuckLakeSqlAction> {
    match statement {
        DFStatement::Statement(statement) => match statement.as_ref() {
            SQLStatement::Set(Set::SingleAssignment {
                scope,
                hivevar,
                variable,
                values,
            }) if is_ducklake_target_file_size_name(variable) => {
                if scope.is_some() {
                    return Err(DataFusionError::NotImplemented(
                        "SET ducklake_target_file_size with scope modifiers is not supported"
                            .into(),
                    ));
                }
                if *hivevar {
                    return Err(DataFusionError::NotImplemented(
                        "SET HIVEVAR ducklake_target_file_size is not supported".into(),
                    ));
                }
                if values.len() != 1 {
                    return Err(DataFusionError::Plan(
                        "SET ducklake_target_file_size only supports single value assignment"
                            .into(),
                    ));
                }
                Ok(DuckLakeSqlAction::SetConfig(format!(
                    "SET ducklake.target_file_size = {}",
                    values[0]
                )))
            }
            SQLStatement::Set(Set::SingleAssignment {
                hivevar,
                variable,
                values,
                ..
            }) if is_ducklake_max_retry_count_name(variable) => {
                if *hivevar {
                    return Err(DataFusionError::NotImplemented(
                        "SET HIVEVAR ducklake_max_retry_count is not supported".into(),
                    ));
                }
                if values.len() != 1 {
                    return Err(DataFusionError::Plan(
                        "SET ducklake_max_retry_count only supports single value assignment".into(),
                    ));
                }
                Ok(DuckLakeSqlAction::SetConfig(format!(
                    "SET ducklake.max_retry_count = {}",
                    values[0]
                )))
            }
            SQLStatement::Set(Set::SingleAssignment {
                hivevar,
                variable,
                values,
                ..
            }) if is_ducklake_default_data_inlining_row_limit_name(variable) => {
                if *hivevar {
                    return Err(DataFusionError::NotImplemented(
                        "SET HIVEVAR ducklake_default_data_inlining_row_limit is not supported"
                            .into(),
                    ));
                }
                if values.len() != 1 {
                    return Err(DataFusionError::Plan(
                        "SET ducklake_default_data_inlining_row_limit only supports single value assignment"
                            .into(),
                    ));
                }
                Ok(DuckLakeSqlAction::SetConfig(format!(
                    "SET ducklake.default_data_inlining_row_limit = {}",
                    values[0]
                )))
            }
            SQLStatement::Set(Set::SingleAssignment {
                hivevar,
                variable,
                values,
                ..
            }) if is_ducklake_default_version_name(variable) => {
                if *hivevar {
                    return Err(DataFusionError::NotImplemented(
                        "SET HIVEVAR ducklake_default_version is not supported".into(),
                    ));
                }
                if values.len() != 1 {
                    return Err(DataFusionError::Plan(
                        "SET ducklake_default_version only supports single value assignment".into(),
                    ));
                }
                Ok(DuckLakeSqlAction::SetConfig(format!(
                    "SET ducklake.default_version = {}",
                    values[0]
                )))
            }
            _ => Ok(DuckLakeSqlAction::Delegate),
        },
        DFStatement::Reset(ResetStatement::Variable(variable))
            if is_ducklake_default_version_name(variable) =>
        {
            Ok(DuckLakeSqlAction::SetConfig(
                "SET ducklake.default_version = ''".into(),
            ))
        }
        DFStatement::Reset(ResetStatement::Variable(variable))
            if is_ducklake_target_file_size_name(variable) =>
        {
            Ok(DuckLakeSqlAction::ResetTargetFileSize)
        }
        DFStatement::Reset(ResetStatement::Variable(variable))
            if is_ducklake_max_retry_count_name(variable) =>
        {
            Ok(DuckLakeSqlAction::ResetMaxRetryCount)
        }
        DFStatement::Reset(ResetStatement::Variable(variable))
            if is_ducklake_default_data_inlining_row_limit_name(variable) =>
        {
            Ok(DuckLakeSqlAction::ResetDefaultDataInliningRowLimit)
        }
        _ => Ok(DuckLakeSqlAction::Delegate),
    }
}

fn is_ducklake_target_file_size_name(name: &ObjectName) -> bool {
    let Some(parts) = name
        .0
        .iter()
        .map(|part| part.as_ident().map(|ident| ident.value.as_str()))
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };

    match parts.as_slice() {
        [name] => name.eq_ignore_ascii_case("ducklake_target_file_size"),
        [prefix, name] => {
            prefix.eq_ignore_ascii_case("ducklake") && name.eq_ignore_ascii_case("target_file_size")
        }
        _ => false,
    }
}

fn is_ducklake_max_retry_count_name(name: &ObjectName) -> bool {
    let Some(parts) = name
        .0
        .iter()
        .map(|part| part.as_ident().map(|ident| ident.value.as_str()))
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };

    match parts.as_slice() {
        [name] => name.eq_ignore_ascii_case("ducklake_max_retry_count"),
        [prefix, name] => {
            prefix.eq_ignore_ascii_case("ducklake") && name.eq_ignore_ascii_case("max_retry_count")
        }
        _ => false,
    }
}

fn is_ducklake_default_version_name(name: &ObjectName) -> bool {
    let Some(parts) = name
        .0
        .iter()
        .map(|part| part.as_ident().map(|ident| ident.value.as_str()))
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };

    match parts.as_slice() {
        [name] => name.eq_ignore_ascii_case("ducklake_default_version"),
        [prefix, name] => {
            prefix.eq_ignore_ascii_case("ducklake") && name.eq_ignore_ascii_case("default_version")
        }
        _ => false,
    }
}

fn is_ducklake_default_data_inlining_row_limit_name(name: &ObjectName) -> bool {
    let Some(parts) = name
        .0
        .iter()
        .map(|part| part.as_ident().map(|ident| ident.value.as_str()))
        .collect::<Option<Vec<_>>>()
    else {
        return false;
    };

    match parts.as_slice() {
        [name] => name.eq_ignore_ascii_case("ducklake_default_data_inlining_row_limit"),
        [prefix, name] => {
            prefix.eq_ignore_ascii_case("ducklake")
                && name.eq_ignore_ascii_case("default_data_inlining_row_limit")
        }
        _ => false,
    }
}

async fn ducklake_update_from_dataframe(
    ctx: &SessionContext,
    statement: &DFStatement,
) -> Result<Option<DataFrame>> {
    let Some(rewrite) = DuckLakeUpdateFromRewrite::try_from_statement(statement)? else {
        return Ok(None);
    };
    let source_key_literals =
        collect_source_key_literals(ctx, &rewrite.source_relation_sql, &rewrite.source_key_sql)
            .await?;
    let predicate = if source_key_literals.is_empty() {
        "1 = 0".to_string()
    } else {
        format!(
            "{} IN ({})",
            rewrite.target_key_sql,
            source_key_literals.join(", ")
        )
    };
    let rewritten_sql = format!(
        "UPDATE {} SET {} WHERE {}",
        rewrite.target_table_sql, rewrite.assignments_sql, predicate
    );
    ctx.sql(&rewritten_sql).await.map(Some)
}

async fn ducklake_delete_using_dataframe(
    ctx: &SessionContext,
    statement: &DFStatement,
) -> Result<Option<DataFrame>> {
    let Some(rewrite) = DuckLakeDeleteUsingRewrite::try_from_statement(statement)? else {
        return Ok(None);
    };
    let source_key_literals =
        collect_source_key_literals(ctx, &rewrite.source_relation_sql, &rewrite.source_key_sql)
            .await?;
    let predicate = if source_key_literals.is_empty() {
        "1 = 0".to_string()
    } else {
        format!(
            "{} IN ({})",
            rewrite.target_key_sql,
            source_key_literals.join(", ")
        )
    };
    let rewritten_sql = format!(
        "DELETE FROM {} WHERE {}",
        rewrite.target_table_sql, predicate
    );
    ctx.sql(&rewritten_sql).await.map(Some)
}

#[derive(Debug)]
struct DuckLakeUpdateFromRewrite {
    target_table_sql: String,
    target_key_sql: String,
    assignments_sql: String,
    source_relation_sql: String,
    source_key_sql: String,
}

impl DuckLakeUpdateFromRewrite {
    fn try_from_statement(statement: &DFStatement) -> Result<Option<Self>> {
        let DFStatement::Statement(statement) = statement else {
            return Ok(None);
        };
        let SQLStatement::Update(update) = statement.as_ref() else {
            return Ok(None);
        };
        Self::try_from_update(update)
    }

    fn try_from_update(update: &Update) -> Result<Option<Self>> {
        if !update.optimizer_hints.is_empty()
            || update.returning.is_some()
            || update.output.is_some()
            || update.or.is_some()
            || !update.order_by.is_empty()
            || update.limit.is_some()
            || !update.table.joins.is_empty()
        {
            return Ok(None);
        }

        let TableFactor::Table {
            name: target_name,
            alias: target_alias,
            ..
        } = &update.table.relation
        else {
            return Ok(None);
        };
        if target_alias.is_some() {
            return Ok(None);
        }
        let Some(source) = single_update_from_source(&update.from) else {
            return Ok(None);
        };
        if !source.joins.is_empty() {
            return Ok(None);
        }
        let Some(source_alias) = table_factor_relation_name_or_alias(&source.relation) else {
            return Ok(None);
        };
        let Some((target_key_sql, source_key_sql)) = joined_mutation_key_columns(
            update.selection.as_ref(),
            target_name,
            source_alias.as_str(),
        ) else {
            return Ok(None);
        };
        if assignments_reference_source(&update.assignments, source_alias.as_str()) {
            return Ok(None);
        }

        Ok(Some(Self {
            target_table_sql: update.table.to_string(),
            target_key_sql,
            assignments_sql: update
                .assignments
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(", "),
            source_relation_sql: source.to_string(),
            source_key_sql,
        }))
    }
}

#[derive(Debug)]
struct DuckLakeDeleteUsingRewrite {
    target_table_sql: String,
    target_key_sql: String,
    source_relation_sql: String,
    source_key_sql: String,
}

impl DuckLakeDeleteUsingRewrite {
    fn try_from_statement(statement: &DFStatement) -> Result<Option<Self>> {
        let DFStatement::Statement(statement) = statement else {
            return Ok(None);
        };
        let SQLStatement::Delete(delete) = statement.as_ref() else {
            return Ok(None);
        };
        Self::try_from_delete(delete)
    }

    fn try_from_delete(delete: &Delete) -> Result<Option<Self>> {
        if !delete.optimizer_hints.is_empty()
            || !delete.tables.is_empty()
            || delete.returning.is_some()
            || delete.output.is_some()
            || !delete.order_by.is_empty()
            || delete.limit.is_some()
        {
            return Ok(None);
        }
        let Some(target) = single_delete_target(&delete.from) else {
            return Ok(None);
        };
        if !target.joins.is_empty() {
            return Ok(None);
        }
        let TableFactor::Table {
            name: target_name,
            alias: target_alias,
            ..
        } = &target.relation
        else {
            return Ok(None);
        };
        if target_alias.is_some() {
            return Ok(None);
        }
        let Some(source) = single_delete_using_source(&delete.using) else {
            return Ok(None);
        };
        if !source.joins.is_empty() {
            return Ok(None);
        }
        let Some(source_alias) = table_factor_relation_name_or_alias(&source.relation) else {
            return Ok(None);
        };
        let Some((target_key_sql, source_key_sql)) = joined_mutation_key_columns(
            delete.selection.as_ref(),
            target_name,
            source_alias.as_str(),
        ) else {
            return Ok(None);
        };

        Ok(Some(Self {
            target_table_sql: target.to_string(),
            target_key_sql,
            source_relation_sql: source.to_string(),
            source_key_sql,
        }))
    }
}

fn single_update_from_source(from: &Option<UpdateTableFromKind>) -> Option<&TableWithJoins> {
    match from {
        Some(UpdateTableFromKind::AfterSet(sources))
        | Some(UpdateTableFromKind::BeforeSet(sources))
            if sources.len() == 1 =>
        {
            Some(&sources[0])
        }
        _ => None,
    }
}

fn single_delete_target(from: &FromTable) -> Option<&TableWithJoins> {
    match from {
        FromTable::WithFromKeyword(targets) | FromTable::WithoutKeyword(targets)
            if targets.len() == 1 =>
        {
            Some(&targets[0])
        }
        _ => None,
    }
}

fn single_delete_using_source(using: &Option<Vec<TableWithJoins>>) -> Option<&TableWithJoins> {
    match using {
        Some(sources) if sources.len() == 1 => Some(&sources[0]),
        _ => None,
    }
}

fn table_factor_relation_name_or_alias(factor: &TableFactor) -> Option<String> {
    match factor {
        TableFactor::Table { name, alias, .. } => alias
            .as_ref()
            .map(|alias| alias.name.value.clone())
            .or_else(|| object_name_last_ident(name).map(str::to_string)),
        TableFactor::Derived { alias, .. } => alias.as_ref().map(|alias| alias.name.value.clone()),
        _ => None,
    }
}

fn joined_mutation_key_columns(
    selection: Option<&SQLExpr>,
    target_name: &ObjectName,
    source_alias: &str,
) -> Option<(String, String)> {
    let selection = strip_nested_expr(selection?);
    let SQLExpr::BinaryOp { left, op, right } = selection else {
        return None;
    };
    if *op != BinaryOperator::Eq {
        return None;
    }
    let left = sql_column_ref(strip_nested_expr(left.as_ref()))?;
    let right = sql_column_ref(strip_nested_expr(right.as_ref()))?;
    match (
        column_ref_side(&left, target_name, source_alias),
        column_ref_side(&right, target_name, source_alias),
    ) {
        (ColumnRefSide::Target, ColumnRefSide::Source) => Some((left.name, right.sql)),
        (ColumnRefSide::Source, ColumnRefSide::Target) => Some((right.name, left.sql)),
        _ => None,
    }
}

fn strip_nested_expr(expr: &SQLExpr) -> &SQLExpr {
    match expr {
        SQLExpr::Nested(inner) => strip_nested_expr(inner),
        other => other,
    }
}

#[derive(Debug)]
struct SqlColumnRef {
    qualifier: Option<String>,
    name: String,
    sql: String,
}

fn sql_column_ref(expr: &SQLExpr) -> Option<SqlColumnRef> {
    match expr {
        SQLExpr::Identifier(ident) => Some(SqlColumnRef {
            qualifier: None,
            name: ident.value.clone(),
            sql: ident.to_string(),
        }),
        SQLExpr::CompoundIdentifier(parts) if parts.len() >= 2 => {
            let qualifier = parts[parts.len() - 2].value.clone();
            let name = parts.last()?.value.clone();
            Some(SqlColumnRef {
                qualifier: Some(qualifier),
                name,
                sql: expr.to_string(),
            })
        }
        _ => None,
    }
}

#[derive(Debug, PartialEq, Eq)]
enum ColumnRefSide {
    Target,
    Source,
    Unknown,
}

fn column_ref_side(
    column_ref: &SqlColumnRef,
    target_name: &ObjectName,
    source_alias: &str,
) -> ColumnRefSide {
    if column_ref
        .qualifier
        .as_deref()
        .is_some_and(|qualifier| qualifier.eq_ignore_ascii_case(source_alias))
    {
        return ColumnRefSide::Source;
    }
    if column_ref.qualifier.is_none()
        || object_name_last_ident(target_name).is_some_and(|target_relation| {
            column_ref
                .qualifier
                .as_deref()
                .is_some_and(|qualifier| qualifier.eq_ignore_ascii_case(target_relation))
        })
    {
        return ColumnRefSide::Target;
    }
    ColumnRefSide::Unknown
}

fn assignments_reference_source(assignments: &[Assignment], source_alias: &str) -> bool {
    let source_prefix = format!("{}.", source_alias.to_ascii_lowercase());
    assignments.iter().any(|assignment| {
        assignment
            .value
            .to_string()
            .to_ascii_lowercase()
            .contains(&source_prefix)
    })
}

fn object_name_last_ident(name: &ObjectName) -> Option<&str> {
    name.0
        .iter()
        .rev()
        .find_map(|part| part.as_ident().map(|ident| ident.value.as_str()))
}

async fn collect_source_key_literals(
    ctx: &SessionContext,
    source_relation_sql: &str,
    source_key_sql: &str,
) -> Result<Vec<String>> {
    let key_query = format!(
        "SELECT DISTINCT {key} AS __ducklake_update_key FROM {source} \
         WHERE {key} IS NOT NULL ORDER BY __ducklake_update_key",
        key = source_key_sql,
        source = source_relation_sql,
    );
    let batches = ctx.sql(&key_query).await?.collect().await?;
    let mut literals = BTreeSet::new();
    for batch in batches {
        if batch.num_columns() != 1 {
            return Err(DataFusionError::Plan(format!(
                "DuckLake joined mutation source-key query returned {} columns",
                batch.num_columns()
            )));
        }
        let column = batch.column(0);
        for row_idx in 0..batch.num_rows() {
            let value = ScalarValue::try_from_array(column.as_ref(), row_idx)?;
            if let Some(literal) = scalar_value_to_mutation_key_literal(&value)? {
                literals.insert(literal);
            }
        }
    }
    Ok(literals.into_iter().collect())
}

fn scalar_value_to_mutation_key_literal(value: &ScalarValue) -> Result<Option<String>> {
    if value.is_null() {
        return Ok(None);
    }
    let literal = match value {
        ScalarValue::Boolean(Some(value)) => {
            if *value {
                "TRUE".to_string()
            } else {
                "FALSE".to_string()
            }
        }
        ScalarValue::Int8(Some(value)) => value.to_string(),
        ScalarValue::Int16(Some(value)) => value.to_string(),
        ScalarValue::Int32(Some(value)) => value.to_string(),
        ScalarValue::Int64(Some(value)) => value.to_string(),
        ScalarValue::UInt8(Some(value)) => value.to_string(),
        ScalarValue::UInt16(Some(value)) => value.to_string(),
        ScalarValue::UInt32(Some(value)) => value.to_string(),
        ScalarValue::UInt64(Some(value)) => value.to_string(),
        ScalarValue::Utf8(Some(value))
        | ScalarValue::LargeUtf8(Some(value))
        | ScalarValue::Utf8View(Some(value)) => {
            format!("'{}'", value.replace('\'', "''"))
        }
        other => {
            return Err(DataFusionError::NotImplemented(format!(
                "ducklake_sql joined mutation lowering does not support source-key literal {other:?}"
            )));
        }
    };
    Ok(Some(literal))
}

fn empty_dataframe(ctx: &SessionContext) -> DataFrame {
    DataFrame::new(
        ctx.state(),
        LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::clone(DFSchema::empty_ref()),
        }),
    )
}
