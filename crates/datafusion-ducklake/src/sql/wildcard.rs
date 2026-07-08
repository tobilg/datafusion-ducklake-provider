async fn ducklake_virtual_column_wildcard_dataframe_for_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Ok(mut statements) = Parser::parse_sql(&DuckLakeWildcardDialect, sql) else {
        return Ok(None);
    };
    if statements.len() != 1 {
        return Ok(None);
    }
    let statement = statements.remove(0);
    let Some(rewrite) =
        DuckLakeVirtualColumnWildcardRewrite::try_from_sql_statement(ctx, &statement).await?
    else {
        return Ok(None);
    };
    ctx.sql(&rewrite.sql).await.map(Some)
}

async fn ducklake_virtual_column_wildcard_dataframe(
    ctx: &SessionContext,
    statement: &DFStatement,
) -> Result<Option<DataFrame>> {
    let Some(rewrite) =
        DuckLakeVirtualColumnWildcardRewrite::try_from_statement(ctx, statement).await?
    else {
        return Ok(None);
    };
    ctx.sql(&rewrite.sql).await.map(Some)
}

#[derive(Debug)]
struct DuckLakePartitioningSql {
    table_ref: TableReference,
    specs: Vec<DuckLakePartitionSpec>,
}

#[derive(Debug)]
struct DuckLakeSortedBySql {
    table_ref: TableReference,
    specs: Vec<DuckLakeSortSpec>,
}

async fn ducklake_partitioning_dataframe_for_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Some(partitioning) = parse_ducklake_partitioning_sql(sql)? else {
        return Ok(None);
    };
    let provider = ctx.table_provider(partitioning.table_ref).await?;
    if alter_ducklake_provider_partitioning(provider.as_ref(), partitioning.specs).await? {
        return Ok(Some(empty_dataframe(ctx)));
    }
    Err(DataFusionError::NotImplemented(
        "DuckLake SET/RESET PARTITIONED BY is only supported for DuckLake table providers".into(),
    ))
}

async fn ducklake_sorted_by_dataframe_for_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let Some(sorted_by) = parse_ducklake_sorted_by_sql(sql)? else {
        return Ok(None);
    };
    let provider = ctx.table_provider(sorted_by.table_ref).await?;
    if alter_ducklake_provider_sorted_by(provider.as_ref(), sorted_by.specs).await? {
        return Ok(Some(empty_dataframe(ctx)));
    }
    Err(DataFusionError::NotImplemented(
        "DuckLake SET/RESET SORTED BY is only supported for DuckLake table providers".into(),
    ))
}

async fn alter_ducklake_provider_partitioning(
    provider: &dyn TableProvider,
    specs: Vec<DuckLakePartitionSpec>,
) -> Result<bool> {
    #[cfg(feature = "sqlite")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::sqlite::SqliteCatalog>>()
    {
        table.alter_partitioning(specs).await?;
        return Ok(true);
    }

    #[cfg(feature = "duckdb")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::duckdb_file::DuckDbCatalog>>()
    {
        table.alter_partitioning(specs).await?;
        return Ok(true);
    }

    #[cfg(feature = "postgres")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::postgres::PostgresCatalog>>()
    {
        table.alter_partitioning(specs).await?;
        return Ok(true);
    }

    #[cfg(feature = "quack")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::quack::QuackCatalog>>()
    {
        table.alter_partitioning(specs).await?;
        return Ok(true);
    }

    #[cfg(not(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )))]
    let _ = (provider, specs);

    Ok(false)
}

async fn alter_ducklake_provider_sorted_by(
    provider: &dyn TableProvider,
    specs: Vec<DuckLakeSortSpec>,
) -> Result<bool> {
    #[cfg(feature = "sqlite")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::sqlite::SqliteCatalog>>()
    {
        table.alter_sorted_by(specs).await?;
        return Ok(true);
    }

    #[cfg(feature = "duckdb")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::duckdb_file::DuckDbCatalog>>()
    {
        table.alter_sorted_by(specs).await?;
        return Ok(true);
    }

    #[cfg(feature = "postgres")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::postgres::PostgresCatalog>>()
    {
        table.alter_sorted_by(specs).await?;
        return Ok(true);
    }

    #[cfg(feature = "quack")]
    if let Some(table) =
        provider.downcast_ref::<DuckLakeTable<ducklake_storage::quack::QuackCatalog>>()
    {
        table.alter_sorted_by(specs).await?;
        return Ok(true);
    }

    #[cfg(not(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    )))]
    let _ = (provider, specs);

    Ok(false)
}

fn parse_ducklake_partitioning_sql(sql: &str) -> Result<Option<DuckLakePartitioningSql>> {
    let mut value = sql.trim();
    if let Some(stripped) = value.strip_suffix(';') {
        value = stripped.trim_end();
    }
    let Some(rest) = strip_keyword(value, "ALTER") else {
        return Ok(None);
    };
    let Some(rest) = strip_keyword(rest, "TABLE") else {
        return Ok(None);
    };
    let Some((table_name, operation)) = split_alter_partitioning_operation(rest) else {
        return Ok(None);
    };
    let table_ref = table_reference_from_raw_name(table_name.trim())?;

    if let Some(rest) = strip_keyword(operation, "SET") {
        let Some(rest) = strip_keyword(rest, "PARTITIONED") else {
            return Ok(None);
        };
        let Some(rest) = strip_keyword(rest, "BY") else {
            return Ok(None);
        };
        let specs = parse_partition_specs(rest)?;
        return Ok(Some(DuckLakePartitioningSql { table_ref, specs }));
    }

    if let Some(rest) = strip_keyword(operation, "RESET") {
        let Some(rest) = strip_keyword(rest, "PARTITIONED") else {
            return Ok(None);
        };
        let Some(rest) = strip_keyword(rest, "BY") else {
            return Ok(None);
        };
        if !rest.trim().is_empty() {
            return Err(DataFusionError::Plan(
                "DuckLake RESET PARTITIONED BY does not accept expressions".into(),
            ));
        }
        return Ok(Some(DuckLakePartitioningSql {
            table_ref,
            specs: Vec::new(),
        }));
    }

    Ok(None)
}

fn parse_ducklake_sorted_by_sql(sql: &str) -> Result<Option<DuckLakeSortedBySql>> {
    let mut value = sql.trim();
    if let Some(stripped) = value.strip_suffix(';') {
        value = stripped.trim_end();
    }
    let Some(rest) = strip_keyword(value, "ALTER") else {
        return Ok(None);
    };
    let Some(rest) = strip_keyword(rest, "TABLE") else {
        return Ok(None);
    };
    let Some((table_name, operation)) = split_alter_partitioning_operation(rest) else {
        return Ok(None);
    };
    let table_ref = table_reference_from_raw_name(table_name.trim())?;

    if let Some(rest) = strip_keyword(operation, "SET") {
        let Some(rest) = strip_keyword(rest, "SORTED") else {
            return Ok(None);
        };
        let Some(rest) = strip_keyword(rest, "BY") else {
            return Ok(None);
        };
        let specs = parse_sorted_by_specs(rest)?;
        return Ok(Some(DuckLakeSortedBySql { table_ref, specs }));
    }

    if let Some(rest) = strip_keyword(operation, "RESET") {
        let Some(rest) = strip_keyword(rest, "SORTED") else {
            return Ok(None);
        };
        let Some(rest) = strip_keyword(rest, "BY") else {
            return Ok(None);
        };
        if !rest.trim().is_empty() {
            return Err(DataFusionError::Plan(
                "DuckLake RESET SORTED BY does not accept expressions".into(),
            ));
        }
        return Ok(Some(DuckLakeSortedBySql {
            table_ref,
            specs: Vec::new(),
        }));
    }

    Ok(None)
}

fn strip_keyword<'a>(raw: &'a str, keyword: &str) -> Option<&'a str> {
    let value = raw.trim_start();
    if value.len() < keyword.len() {
        return None;
    }
    let (head, tail) = value.split_at(keyword.len());
    if !head.eq_ignore_ascii_case(keyword) {
        return None;
    }
    if tail
        .chars()
        .next()
        .is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return None;
    }
    Some(tail)
}

fn split_alter_partitioning_operation(raw: &str) -> Option<(&str, &str)> {
    let mut in_quote = false;
    let mut chars = raw.char_indices().peekable();
    while let Some((idx, ch)) = chars.next() {
        if in_quote {
            if ch == '"' {
                if chars.peek().is_some_and(|(_, next)| *next == '"') {
                    chars.next();
                } else {
                    in_quote = false;
                }
            }
            continue;
        }
        if ch == '"' {
            in_quote = true;
            continue;
        }
        if starts_keyword_at(raw, idx, "SET") || starts_keyword_at(raw, idx, "RESET") {
            let (table_name, operation) = raw.split_at(idx);
            return Some((table_name, operation));
        }
    }
    None
}

fn starts_keyword_at(raw: &str, idx: usize, keyword: &str) -> bool {
    if !raw.is_char_boundary(idx) {
        return false;
    }
    let before_ok = raw[..idx]
        .chars()
        .next_back()
        .is_none_or(|ch| !(ch.is_ascii_alphanumeric() || ch == '_' || ch == '"'));
    if !before_ok || raw.len() < idx + keyword.len() {
        return false;
    }
    let (head, tail) = raw[idx..].split_at(keyword.len());
    head.eq_ignore_ascii_case(keyword)
        && tail
            .chars()
            .next()
            .is_none_or(|ch| !(ch.is_ascii_alphanumeric() || ch == '_'))
}

fn table_reference_from_raw_name(raw: &str) -> Result<TableReference> {
    let parts = split_object_name_parts(raw)?;
    match parts.as_slice() {
        [table] => Ok(TableReference::bare(table.clone())),
        [schema, table] => Ok(TableReference::partial(schema.clone(), table.clone())),
        [catalog, schema, table] => Ok(TableReference::full(
            catalog.clone(),
            schema.clone(),
            table.clone(),
        )),
        _ => Err(DataFusionError::Plan(format!(
            "DuckLake ALTER TABLE expects a one-, two-, or three-part table name, got {raw}"
        ))),
    }
}

fn split_object_name_parts(raw: &str) -> Result<Vec<String>> {
    let mut parts = Vec::new();
    let mut current = String::new();
    let mut chars = raw.trim().chars().peekable();
    let mut quoted = false;
    while let Some(ch) = chars.next() {
        if quoted {
            if ch == '"' {
                if chars.peek() == Some(&'"') {
                    chars.next();
                    current.push('"');
                } else {
                    quoted = false;
                }
            } else {
                current.push(ch);
            }
            continue;
        }
        match ch {
            '"' => quoted = true,
            '.' => {
                let part = current.trim();
                if part.is_empty() {
                    return Err(DataFusionError::Plan(format!(
                        "DuckLake identifier {raw} contains an empty part"
                    )));
                }
                parts.push(part.to_string());
                current.clear();
            }
            ch => current.push(ch),
        }
    }
    if quoted {
        return Err(DataFusionError::Plan(format!(
            "DuckLake identifier {raw} has an unterminated quote"
        )));
    }
    let part = current.trim();
    if part.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake identifier {raw} contains an empty part"
        )));
    }
    parts.push(part.to_string());
    Ok(parts)
}

fn parse_partition_specs(raw: &str) -> Result<Vec<DuckLakePartitionSpec>> {
    let value = raw.trim();
    if !value.starts_with('(') || !value.ends_with(')') {
        return Err(DataFusionError::Plan(
            "DuckLake SET PARTITIONED BY expects a parenthesized expression list".into(),
        ));
    }
    let inner = &value[1..value.len() - 1];
    split_top_level_commas(inner)
        .into_iter()
        .map(parse_partition_spec)
        .collect()
}

fn parse_sorted_by_specs(raw: &str) -> Result<Vec<DuckLakeSortSpec>> {
    let value = raw.trim();
    if !value.starts_with('(') || !value.ends_with(')') {
        return Err(DataFusionError::Plan(
            "DuckLake SET SORTED BY expects a parenthesized expression list".into(),
        ));
    }
    let inner = &value[1..value.len() - 1];
    split_top_level_commas(inner)
        .into_iter()
        .map(parse_sorted_by_spec)
        .collect()
}

fn parse_sorted_by_spec(raw: &str) -> Result<DuckLakeSortSpec> {
    let mut expression = raw.trim();
    if expression.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake SET SORTED BY contains an empty sort key".into(),
        ));
    }

    let mut null_order = "NULLS_LAST".to_string();
    if let Some(before) = strip_suffix_word(expression, "LAST")
        && let Some(before_nulls) = strip_suffix_word(before, "NULLS")
    {
        expression = before_nulls.trim_end();
        null_order = "NULLS_LAST".to_string();
    } else if let Some(before) = strip_suffix_word(expression, "FIRST")
        && let Some(before_nulls) = strip_suffix_word(before, "NULLS")
    {
        expression = before_nulls.trim_end();
        null_order = "NULLS_FIRST".to_string();
    }

    let mut sort_direction = "ASC".to_string();
    if let Some(before) = strip_suffix_word(expression, "DESC") {
        expression = before.trim_end();
        sort_direction = "DESC".to_string();
    } else if let Some(before) = strip_suffix_word(expression, "ASC") {
        expression = before.trim_end();
    }

    if expression.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake SET SORTED BY contains an empty sort expression".into(),
        ));
    }

    Ok(DuckLakeSortSpec {
        expression: expression.to_string(),
        sort_direction,
        null_order,
    })
}

fn strip_suffix_word<'a>(raw: &'a str, keyword: &str) -> Option<&'a str> {
    let value = raw.trim_end();
    if value.len() < keyword.len() {
        return None;
    }
    let start = value.len() - keyword.len();
    let (before, suffix) = value.split_at(start);
    if !suffix.eq_ignore_ascii_case(keyword) {
        return None;
    }
    if before
        .chars()
        .next_back()
        .is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return None;
    }
    Some(before)
}

fn split_top_level_commas(raw: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth = 0_i32;
    let mut in_quote = false;
    let mut start = 0_usize;
    let mut chars = raw.char_indices().peekable();
    while let Some((idx, ch)) = chars.next() {
        if in_quote {
            if ch == '"' {
                if chars.peek().is_some_and(|(_, next)| *next == '"') {
                    chars.next();
                } else {
                    in_quote = false;
                }
            }
            continue;
        }
        match ch {
            '"' => in_quote = true,
            '(' | '[' | '<' => depth += 1,
            ')' | ']' | '>' => depth -= 1,
            ',' if depth == 0 => {
                parts.push(raw[start..idx].trim());
                start = idx + 1;
            }
            _ => {}
        }
    }
    parts.push(raw[start..].trim());
    parts.into_iter().filter(|part| !part.is_empty()).collect()
}

fn parse_partition_spec(raw: &str) -> Result<DuckLakePartitionSpec> {
    let expr = raw.trim();
    if let Some((function, inner)) = parse_function_call(expr) {
        let function = function.to_ascii_lowercase();
        return match function.as_str() {
            "year" | "month" | "day" | "hour" => {
                let transform = match function.as_str() {
                    "year" => PartitionTransform::Year,
                    "month" => PartitionTransform::Month,
                    "day" => PartitionTransform::Day,
                    "hour" => PartitionTransform::Hour,
                    _ => unreachable!(),
                };
                Ok(DuckLakePartitionSpec {
                    column_path: parse_partition_column_path(inner)?,
                    transform,
                })
            }
            "bucket" => {
                let args = split_top_level_commas(inner);
                if args.len() != 2 {
                    return Err(DataFusionError::Plan(
                        "DuckLake bucket partition transform expects bucket(count, column)".into(),
                    ));
                }
                let bucket_count = args[0].trim().parse::<u32>().map_err(|_| {
                    DataFusionError::Plan(format!(
                        "DuckLake bucket partition count is not a positive integer: {}",
                        args[0]
                    ))
                })?;
                if bucket_count == 0 {
                    return Err(DataFusionError::Plan(
                        "DuckLake bucket partition count must be positive".into(),
                    ));
                }
                Ok(DuckLakePartitionSpec {
                    column_path: parse_partition_column_path(args[1])?,
                    transform: PartitionTransform::Bucket(bucket_count),
                })
            }
            _ => Err(DataFusionError::NotImplemented(format!(
                "DuckLake partition transform {function} is not supported"
            ))),
        };
    }

    Ok(DuckLakePartitionSpec {
        column_path: parse_partition_column_path(expr)?,
        transform: PartitionTransform::Identity,
    })
}

fn parse_function_call(raw: &str) -> Option<(&str, &str)> {
    let open = raw.find('(')?;
    if !raw.ends_with(')') {
        return None;
    }
    let function = raw[..open].trim();
    if function.is_empty()
        || !function
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return None;
    }
    Some((function, &raw[open + 1..raw.len() - 1]))
}

fn parse_partition_column_path(raw: &str) -> Result<Vec<String>> {
    let parts = split_object_name_parts(raw.trim())?;
    if parts.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake SET PARTITIONED BY column path is empty".into(),
        ));
    }
    Ok(parts)
}

#[derive(Debug)]
struct DuckLakeVirtualColumnWildcardRewrite {
    sql: String,
}

impl DuckLakeVirtualColumnWildcardRewrite {
    async fn try_from_statement(
        ctx: &SessionContext,
        statement: &DFStatement,
    ) -> Result<Option<Self>> {
        let DFStatement::Statement(statement) = statement else {
            return Ok(None);
        };
        Self::try_from_sql_statement(ctx, statement.as_ref()).await
    }

    async fn try_from_sql_statement(
        ctx: &SessionContext,
        statement: &SQLStatement,
    ) -> Result<Option<Self>> {
        let SQLStatement::Query(query) = statement else {
            return Ok(None);
        };
        let mut rewritten_query = query.clone();
        let SetExpr::Select(select) = rewritten_query.body.as_mut() else {
            return Ok(None);
        };
        if select.from.len() != 1 {
            return Ok(None);
        }
        let table = &select.from[0];
        if !table.joins.is_empty() {
            return Ok(None);
        }
        let TableFactor::Table { name, alias, .. } = &table.relation else {
            return Ok(None);
        };
        if alias_has_column_or_index_aliases(alias.as_ref()) {
            return Ok(None);
        }
        let has_virtual_reference = select
            .projection
            .iter()
            .any(select_item_references_virtual_column);
        let wildcard_count = select
            .projection
            .iter()
            .filter(|item| {
                matches!(
                    item,
                    SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
                )
            })
            .count();
        if wildcard_count != 1 || !has_virtual_reference {
            return Ok(None);
        }

        let Some(physical_columns) = ducklake_physical_columns_for_virtual_table(ctx, name).await?
        else {
            return Ok(None);
        };
        let mut projection = Vec::with_capacity(select.projection.len() + physical_columns.len());
        for item in &select.projection {
            if is_select_item_wildcard(item) {
                let Some(wildcard) = virtual_table_wildcard(item, name, alias.as_ref())? else {
                    return Ok(None);
                };
                projection.extend(expand_virtual_table_wildcard(&wildcard, &physical_columns)?);
            } else {
                projection.push(item.clone());
            }
        }
        select.projection = projection;

        Ok(Some(Self {
            sql: SQLStatement::Query(rewritten_query).to_string(),
        }))
    }
}

#[derive(Debug)]
struct DuckLakeWildcardDialect;

impl SqlParserDialect for DuckLakeWildcardDialect {
    fn is_identifier_start(&self, ch: char) -> bool {
        ch.is_alphabetic() || ch == '_'
    }

    fn is_identifier_part(&self, ch: char) -> bool {
        ch.is_alphabetic() || ch.is_ascii_digit() || ch == '$' || ch == '_'
    }

    fn supports_trailing_commas(&self) -> bool {
        true
    }

    fn supports_select_wildcard_except(&self) -> bool {
        true
    }

    fn supports_select_wildcard_exclude(&self) -> bool {
        true
    }

    fn supports_select_wildcard_replace(&self) -> bool {
        true
    }

    fn supports_select_wildcard_ilike(&self) -> bool {
        true
    }

    fn supports_select_wildcard_rename(&self) -> bool {
        true
    }

    fn supports_select_wildcard_with_alias(&self) -> bool {
        true
    }
}

#[derive(Debug, Clone)]
enum PhysicalColumnQualifier {
    Unqualified,
    Qualified(Vec<Ident>),
}

#[derive(Debug, Clone)]
struct VirtualTableWildcard {
    qualifier: PhysicalColumnQualifier,
    options: WildcardAdditionalOptions,
}

fn is_select_item_wildcard(item: &SelectItem) -> bool {
    matches!(
        item,
        SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(_, _)
    )
}

fn virtual_table_wildcard(
    item: &SelectItem,
    table_name: &ObjectName,
    alias: Option<&TableAlias>,
) -> Result<Option<VirtualTableWildcard>> {
    match item {
        SelectItem::Wildcard(options) => {
            if !supported_virtual_wildcard_options(options)? {
                return Ok(None);
            }
            Ok(Some(VirtualTableWildcard {
                qualifier: match alias {
                    Some(alias) => PhysicalColumnQualifier::Qualified(vec![alias.name.clone()]),
                    None => PhysicalColumnQualifier::Unqualified,
                },
                options: options.clone(),
            }))
        }
        SelectItem::QualifiedWildcard(
            SelectItemQualifiedWildcardKind::ObjectName(qualifier),
            options,
        ) => {
            if !supported_virtual_wildcard_options(options)?
                || !object_name_matches_table_or_alias(qualifier, table_name, alias)
            {
                return Ok(None);
            }
            Ok(
                object_name_idents(qualifier).map(|parts| VirtualTableWildcard {
                    qualifier: PhysicalColumnQualifier::Qualified(parts),
                    options: options.clone(),
                }),
            )
        }
        _ => Ok(None),
    }
}

fn alias_has_column_or_index_aliases(alias: Option<&TableAlias>) -> bool {
    alias.is_some_and(|alias| !alias.columns.is_empty() || alias.at.is_some())
}

fn plain_wildcard_options(options: &WildcardAdditionalOptions) -> bool {
    options.opt_ilike.is_none()
        && options.opt_exclude.is_none()
        && options.opt_except.is_none()
        && options.opt_replace.is_none()
        && options.opt_rename.is_none()
        && options.opt_alias.is_none()
}

fn supported_virtual_wildcard_options(options: &WildcardAdditionalOptions) -> Result<bool> {
    Ok(options.opt_ilike.is_some()
        || options.opt_exclude.is_some()
        || options.opt_except.is_some()
        || options.opt_replace.is_some()
        || options.opt_rename.is_some()
        || options.opt_alias.is_some()
        || plain_wildcard_options(options))
}

fn expand_virtual_table_wildcard(
    wildcard: &VirtualTableWildcard,
    physical_columns: &[String],
) -> Result<Vec<SelectItem>> {
    let included = included_wildcard_columns(&wildcard.options, physical_columns);
    let excluded = excluded_wildcard_columns(&wildcard.options);
    let output_columns = included
        .iter()
        .filter(|column| {
            !excluded
                .iter()
                .any(|excluded| excluded.eq_ignore_ascii_case(column))
        })
        .collect::<Vec<_>>();
    if output_columns.is_empty() {
        return Err(DataFusionError::Plan(
            "DuckLake virtual-column wildcard expansion produced no physical columns".into(),
        ));
    }
    let renamed = renamed_wildcard_columns(&wildcard.options);
    let replaced = replaced_wildcard_columns(&wildcard.options);
    validate_no_duplicate_wildcard_targets("EXCLUDE/EXCEPT", &excluded)?;
    validate_no_duplicate_wildcard_targets(
        "RENAME",
        &renamed
            .iter()
            .map(|rename| rename.ident.value.clone())
            .collect::<Vec<_>>(),
    )?;
    validate_no_duplicate_wildcard_targets(
        "REPLACE",
        &replaced
            .iter()
            .map(|replace| replace.column_name.value.clone())
            .collect::<Vec<_>>(),
    )?;
    validate_wildcard_option_targets("EXCLUDE/EXCEPT", &excluded, &included)?;
    validate_wildcard_option_targets(
        "RENAME",
        &renamed
            .iter()
            .map(|rename| rename.ident.value.clone())
            .collect::<Vec<_>>(),
        &included,
    )?;
    validate_wildcard_option_targets(
        "REPLACE",
        &replaced
            .iter()
            .map(|replace| replace.column_name.value.clone())
            .collect::<Vec<_>>(),
        &included,
    )?;
    validate_wildcard_option_conflicts(&excluded, &renamed, &replaced)?;

    let mut output_names: Vec<String> = Vec::with_capacity(output_columns.len());
    for column in &output_columns {
        let output_name = if let Some(alias) = &wildcard.options.opt_alias {
            alias.value.clone()
        } else if let Some(rename) = renamed
            .iter()
            .find(|rename| rename.ident.value.eq_ignore_ascii_case(column))
        {
            rename.alias.value.clone()
        } else {
            (*column).clone()
        };
        if output_names
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(&output_name))
        {
            return Err(DataFusionError::Plan(format!(
                "DuckLake wildcard expansion would produce duplicate output column name \
                 {output_name:?}; DataFusion requires unique projection names"
            )));
        }
        output_names.push(output_name);
    }

    let mut expanded = Vec::new();
    for column in output_columns {
        let expr = physical_column_expr(&wildcard.qualifier, column);
        if let Some(replace) = replaced
            .iter()
            .find(|replace| replace.column_name.value.eq_ignore_ascii_case(column))
        {
            expanded.push(SelectItem::ExprWithAlias {
                expr: replace.expr.clone(),
                alias: wildcard
                    .options
                    .opt_alias
                    .clone()
                    .unwrap_or_else(|| replace.column_name.clone()),
            });
        } else if let Some(alias) = &wildcard.options.opt_alias {
            expanded.push(SelectItem::ExprWithAlias {
                expr,
                alias: alias.clone(),
            });
        } else if let Some(rename) = renamed
            .iter()
            .find(|rename| rename.ident.value.eq_ignore_ascii_case(column))
        {
            expanded.push(SelectItem::ExprWithAlias {
                expr,
                alias: rename.alias.clone(),
            });
        } else {
            expanded.push(SelectItem::UnnamedExpr(expr));
        }
    }
    Ok(expanded)
}

fn included_wildcard_columns(
    options: &WildcardAdditionalOptions,
    physical_columns: &[String],
) -> Vec<String> {
    let Some(ilike) = &options.opt_ilike else {
        return physical_columns.to_vec();
    };
    physical_columns
        .iter()
        .filter(|column| sql_ilike_pattern_matches(&ilike.pattern, column))
        .cloned()
        .collect()
}

fn excluded_wildcard_columns(options: &WildcardAdditionalOptions) -> Vec<String> {
    let mut excluded = Vec::new();
    if let Some(exclude) = &options.opt_exclude {
        match exclude {
            ExcludeSelectItem::Single(name) => push_object_name_last_ident(&mut excluded, name),
            ExcludeSelectItem::Multiple(names) => {
                for name in names {
                    push_object_name_last_ident(&mut excluded, name);
                }
            }
        }
    }
    if let Some(except) = &options.opt_except {
        excluded.extend(except_select_item_idents(except));
    }
    excluded
}

fn renamed_wildcard_columns(options: &WildcardAdditionalOptions) -> Vec<IdentWithAlias> {
    match &options.opt_rename {
        Some(RenameSelectItem::Single(rename)) => vec![rename.clone()],
        Some(RenameSelectItem::Multiple(renames)) => renames.clone(),
        None => Vec::new(),
    }
}

fn replaced_wildcard_columns(options: &WildcardAdditionalOptions) -> Vec<ReplaceSelectElement> {
    options
        .opt_replace
        .as_ref()
        .map(|replace| replace.items.iter().map(|item| (**item).clone()).collect())
        .unwrap_or_default()
}

fn except_select_item_idents(except: &ExceptSelectItem) -> Vec<String> {
    let mut excluded = vec![except.first_element.value.clone()];
    excluded.extend(
        except
            .additional_elements
            .iter()
            .map(|ident| ident.value.clone()),
    );
    excluded
}

fn push_object_name_last_ident(columns: &mut Vec<String>, name: &ObjectName) {
    if let Some(ident) = object_name_last_ident(name) {
        columns.push(ident.to_string());
    }
}

fn validate_wildcard_option_targets(
    option_name: &str,
    targets: &[String],
    physical_columns: &[String],
) -> Result<()> {
    for target in targets {
        if !physical_columns
            .iter()
            .any(|column| column.eq_ignore_ascii_case(target))
        {
            return Err(DataFusionError::Plan(format!(
                "DuckLake virtual-column wildcard {option_name} references column {target:?}, which is not in the physical wildcard expansion"
            )));
        }
    }
    Ok(())
}

fn validate_no_duplicate_wildcard_targets(option_name: &str, targets: &[String]) -> Result<()> {
    for (idx, target) in targets.iter().enumerate() {
        if targets[..idx]
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(target))
        {
            return Err(DataFusionError::Plan(format!(
                "DuckLake virtual-column wildcard {option_name} contains duplicate column {target:?}"
            )));
        }
    }
    Ok(())
}

fn sql_ilike_pattern_matches(pattern: &str, value: &str) -> bool {
    let pattern = pattern
        .chars()
        .flat_map(|ch| ch.to_lowercase())
        .collect::<Vec<_>>();
    let value = value
        .chars()
        .flat_map(|ch| ch.to_lowercase())
        .collect::<Vec<_>>();
    let mut memo = vec![vec![None; value.len() + 1]; pattern.len() + 1];

    fn matches_at(
        pattern: &[char],
        value: &[char],
        pattern_index: usize,
        value_index: usize,
        memo: &mut [Vec<Option<bool>>],
    ) -> bool {
        if let Some(result) = memo[pattern_index][value_index] {
            return result;
        }

        let result = if pattern_index == pattern.len() {
            value_index == value.len()
        } else {
            match pattern[pattern_index] {
                '%' => {
                    matches_at(pattern, value, pattern_index + 1, value_index, memo)
                        || (value_index < value.len()
                            && matches_at(pattern, value, pattern_index, value_index + 1, memo))
                }
                '_' => {
                    value_index < value.len()
                        && matches_at(pattern, value, pattern_index + 1, value_index + 1, memo)
                }
                literal => {
                    value_index < value.len()
                        && literal == value[value_index]
                        && matches_at(pattern, value, pattern_index + 1, value_index + 1, memo)
                }
            }
        };

        memo[pattern_index][value_index] = Some(result);
        result
    }

    matches_at(&pattern, &value, 0, 0, &mut memo)
}

fn validate_wildcard_option_conflicts(
    excluded: &[String],
    renamed: &[IdentWithAlias],
    replaced: &[ReplaceSelectElement],
) -> Result<()> {
    for rename in renamed {
        if excluded
            .iter()
            .any(|excluded| excluded.eq_ignore_ascii_case(&rename.ident.value))
        {
            return Err(DataFusionError::Plan(format!(
                "DuckLake virtual-column wildcard cannot both EXCLUDE/EXCEPT and RENAME column {:?}",
                rename.ident.value
            )));
        }
    }
    for replace in replaced {
        if excluded
            .iter()
            .any(|excluded| excluded.eq_ignore_ascii_case(&replace.column_name.value))
        {
            return Err(DataFusionError::Plan(format!(
                "DuckLake virtual-column wildcard cannot both EXCLUDE/EXCEPT and REPLACE column {:?}",
                replace.column_name.value
            )));
        }
        if renamed.iter().any(|rename| {
            rename
                .ident
                .value
                .eq_ignore_ascii_case(&replace.column_name.value)
        }) {
            return Err(DataFusionError::Plan(format!(
                "DuckLake virtual-column wildcard cannot both RENAME and REPLACE column {:?}",
                replace.column_name.value
            )));
        }
    }
    Ok(())
}

fn select_item_references_virtual_column(item: &SelectItem) -> bool {
    match item {
        SelectItem::UnnamedExpr(expr)
        | SelectItem::ExprWithAlias { expr, .. }
        | SelectItem::ExprWithAliases { expr, .. } => {
            sql_expr_references_virtual_column(strip_nested_expr(expr))
        }
        SelectItem::QualifiedWildcard(_, _) | SelectItem::Wildcard(_) => false,
    }
}

fn sql_expr_references_virtual_column(expr: &SQLExpr) -> bool {
    match expr {
        SQLExpr::Identifier(ident) => is_virtual_column_name(&ident.value),
        SQLExpr::CompoundIdentifier(parts) => parts
            .last()
            .is_some_and(|ident| is_virtual_column_name(&ident.value)),
        SQLExpr::CompoundFieldAccess { root, .. }
        | SQLExpr::JsonAccess { value: root, .. }
        | SQLExpr::IsFalse(root)
        | SQLExpr::IsNotFalse(root)
        | SQLExpr::IsTrue(root)
        | SQLExpr::IsNotTrue(root)
        | SQLExpr::IsNull(root)
        | SQLExpr::IsNotNull(root)
        | SQLExpr::IsUnknown(root)
        | SQLExpr::IsNotUnknown(root)
        | SQLExpr::IsNormalized { expr: root, .. }
        | SQLExpr::UnaryOp { expr: root, .. }
        | SQLExpr::Cast { expr: root, .. }
        | SQLExpr::Extract { expr: root, .. }
        | SQLExpr::Ceil { expr: root, .. }
        | SQLExpr::Floor { expr: root, .. }
        | SQLExpr::Collate { expr: root, .. }
        | SQLExpr::Nested(root)
        | SQLExpr::Prefixed { value: root, .. }
        | SQLExpr::OuterJoin(root)
        | SQLExpr::Prior(root) => sql_expr_references_virtual_column(root),
        SQLExpr::IsDistinctFrom(left, right)
        | SQLExpr::IsNotDistinctFrom(left, right)
        | SQLExpr::BinaryOp { left, right, .. }
        | SQLExpr::AllOp { left, right, .. } => {
            sql_expr_references_virtual_column(left) || sql_expr_references_virtual_column(right)
        }
        SQLExpr::AnyOp { left, right, .. } => {
            sql_expr_references_virtual_column(left) || sql_expr_references_virtual_column(right)
        }
        SQLExpr::InList { expr, list, .. } => {
            sql_expr_references_virtual_column(expr)
                || list.iter().any(sql_expr_references_virtual_column)
        }
        SQLExpr::InSubquery { expr, .. } | SQLExpr::InUnnest { expr, .. } => {
            sql_expr_references_virtual_column(expr)
        }
        SQLExpr::Between {
            expr, low, high, ..
        } => {
            sql_expr_references_virtual_column(expr)
                || sql_expr_references_virtual_column(low)
                || sql_expr_references_virtual_column(high)
        }
        SQLExpr::Like { expr, pattern, .. }
        | SQLExpr::ILike { expr, pattern, .. }
        | SQLExpr::SimilarTo { expr, pattern, .. }
        | SQLExpr::RLike { expr, pattern, .. } => {
            sql_expr_references_virtual_column(expr) || sql_expr_references_virtual_column(pattern)
        }
        SQLExpr::Convert { expr, styles, .. } => {
            sql_expr_references_virtual_column(expr)
                || styles.iter().any(sql_expr_references_virtual_column)
        }
        SQLExpr::AtTimeZone {
            timestamp,
            time_zone,
        } => {
            sql_expr_references_virtual_column(timestamp)
                || sql_expr_references_virtual_column(time_zone)
        }
        SQLExpr::Position { expr, r#in } => {
            sql_expr_references_virtual_column(expr) || sql_expr_references_virtual_column(r#in)
        }
        SQLExpr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            sql_expr_references_virtual_column(expr)
                || substring_from
                    .as_deref()
                    .is_some_and(sql_expr_references_virtual_column)
                || substring_for
                    .as_deref()
                    .is_some_and(sql_expr_references_virtual_column)
        }
        SQLExpr::Trim {
            expr,
            trim_what,
            trim_characters,
            ..
        } => {
            sql_expr_references_virtual_column(expr)
                || trim_what
                    .as_deref()
                    .is_some_and(sql_expr_references_virtual_column)
                || trim_characters
                    .as_ref()
                    .is_some_and(|chars| chars.iter().any(sql_expr_references_virtual_column))
        }
        SQLExpr::Overlay {
            expr,
            overlay_what,
            overlay_from,
            overlay_for,
        } => {
            sql_expr_references_virtual_column(expr)
                || sql_expr_references_virtual_column(overlay_what)
                || sql_expr_references_virtual_column(overlay_from)
                || overlay_for
                    .as_deref()
                    .is_some_and(sql_expr_references_virtual_column)
        }
        SQLExpr::Function(function) => {
            function_arguments_reference_virtual_column(&function.parameters)
                || function_arguments_reference_virtual_column(&function.args)
                || function
                    .filter
                    .as_deref()
                    .is_some_and(sql_expr_references_virtual_column)
                || function
                    .within_group
                    .iter()
                    .any(|order_by| sql_expr_references_virtual_column(&order_by.expr))
        }
        SQLExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand
                .as_deref()
                .is_some_and(sql_expr_references_virtual_column)
                || conditions.iter().any(|case_when| {
                    sql_expr_references_virtual_column(&case_when.condition)
                        || sql_expr_references_virtual_column(&case_when.result)
                })
                || else_result
                    .as_deref()
                    .is_some_and(sql_expr_references_virtual_column)
        }
        SQLExpr::GroupingSets(groups) | SQLExpr::Cube(groups) | SQLExpr::Rollup(groups) => groups
            .iter()
            .flatten()
            .any(sql_expr_references_virtual_column),
        SQLExpr::Tuple(values) => values.iter().any(sql_expr_references_virtual_column),
        SQLExpr::Struct { values, .. } => values.iter().any(sql_expr_references_virtual_column),
        SQLExpr::Named { expr, .. } => sql_expr_references_virtual_column(expr),
        _ => false,
    }
}

fn function_arguments_reference_virtual_column(args: &FunctionArguments) -> bool {
    match args {
        FunctionArguments::None | FunctionArguments::Subquery(_) => false,
        FunctionArguments::List(args) => {
            args.args.iter().any(function_arg_references_virtual_column)
        }
    }
}

fn function_arg_references_virtual_column(arg: &FunctionArg) -> bool {
    match arg {
        FunctionArg::Named { arg, .. } | FunctionArg::Unnamed(arg) => {
            function_arg_expr_references_virtual_column(arg)
        }
        FunctionArg::ExprNamed { name, arg, .. } => {
            sql_expr_references_virtual_column(name)
                || function_arg_expr_references_virtual_column(arg)
        }
    }
}

fn function_arg_expr_references_virtual_column(arg: &FunctionArgExpr) -> bool {
    match arg {
        FunctionArgExpr::Expr(expr) => sql_expr_references_virtual_column(expr),
        FunctionArgExpr::QualifiedWildcard(name) => {
            object_name_last_ident(name).is_some_and(is_virtual_column_name)
        }
        FunctionArgExpr::Wildcard | FunctionArgExpr::WildcardWithOptions(_) => false,
    }
}

fn is_virtual_column_name(name: &str) -> bool {
    VIRTUAL_COLUMN_NAMES
        .iter()
        .any(|virtual_name| virtual_name.eq_ignore_ascii_case(name))
}

async fn ducklake_physical_columns_for_virtual_table(
    ctx: &SessionContext,
    name: &ObjectName,
) -> Result<Option<Vec<String>>> {
    let Some(table_ref) = object_name_to_table_reference(name) else {
        return Ok(None);
    };
    let Ok(provider) = ctx.table_provider(table_ref).await else {
        return Ok(None);
    };
    let schema = provider.schema();
    if schema
        .metadata()
        .get(DUCKLAKE_VIRTUAL_SCHEMA_METADATA_KEY)
        .map(String::as_str)
        != Some(DUCKLAKE_VIRTUAL_SCHEMA_METADATA_VALUE)
    {
        return Ok(None);
    }
    let fields = schema.fields();
    if fields.len() < VIRTUAL_COLUMN_NAMES.len() {
        return Ok(None);
    }
    let physical_len = fields.len() - VIRTUAL_COLUMN_NAMES.len();
    let suffix_matches = fields[physical_len..]
        .iter()
        .map(|field| field.name().as_str())
        .eq(VIRTUAL_COLUMN_NAMES);
    if !suffix_matches {
        return Ok(None);
    }
    Ok(Some(
        fields[..physical_len]
            .iter()
            .map(|field| field.name().clone())
            .collect(),
    ))
}

fn physical_column_expr(qualifier: &PhysicalColumnQualifier, column: &str) -> SQLExpr {
    let column = Ident::with_quote('"', column);
    match qualifier {
        PhysicalColumnQualifier::Unqualified => SQLExpr::Identifier(column),
        PhysicalColumnQualifier::Qualified(parts) => {
            let mut parts = parts.clone();
            parts.push(column);
            SQLExpr::CompoundIdentifier(parts)
        }
    }
}

fn object_name_matches_table_or_alias(
    qualifier: &ObjectName,
    table_name: &ObjectName,
    alias: Option<&TableAlias>,
) -> bool {
    let Some(qualifier_parts) = object_name_ident_values(qualifier) else {
        return false;
    };
    if let Some(alias) = alias {
        return qualifier_parts.len() == 1
            && qualifier_parts[0].eq_ignore_ascii_case(&alias.name.value);
    }

    let Some(table_parts) = object_name_ident_values(table_name) else {
        return false;
    };
    qualifier_parts
        .iter()
        .zip(table_parts.iter())
        .all(|(left, right)| left.eq_ignore_ascii_case(right))
        && qualifier_parts.len() == table_parts.len()
        || (qualifier_parts.len() == 1
            && table_parts
                .last()
                .is_some_and(|table| qualifier_parts[0].eq_ignore_ascii_case(table)))
}

fn object_name_idents(name: &ObjectName) -> Option<Vec<Ident>> {
    name.0.iter().map(|part| part.as_ident().cloned()).collect()
}

fn object_name_ident_values(name: &ObjectName) -> Option<Vec<String>> {
    name.0
        .iter()
        .map(|part| part.as_ident().map(|ident| ident.value.clone()))
        .collect()
}

fn object_name_to_table_reference(name: &ObjectName) -> Option<TableReference> {
    let parts = name
        .0
        .iter()
        .map(|part| part.as_ident().map(|ident| ident.value.clone()))
        .collect::<Option<Vec<_>>>()?;
    match parts.as_slice() {
        [table] => Some(TableReference::bare(table.clone())),
        [schema, table] => Some(TableReference::partial(schema.clone(), table.clone())),
        [catalog, schema, table] => Some(TableReference::full(
            catalog.clone(),
            schema.clone(),
            table.clone(),
        )),
        _ => None,
    }
}

#[cfg(feature = "sqlite")]
struct DuckLakeAlterColumnNullabilitySql {
    table_ref: TableReference,
    table_sql: String,
    column_path: Vec<String>,
    column_sql: String,
    nulls_allowed: bool,
}
