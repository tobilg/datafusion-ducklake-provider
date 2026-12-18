// Nested schemas (DuckLake 1.1). DataFusion names a table by at most three
// parts, so a nested schema is one DataFusion schema whose name is its path
// joined with dots: `lake.sales.europe.orders` is `lake."sales.europe".orders`.

/// Whether `name` starts with an attached DuckLake catalog and has at least
/// `min_parts` plain identifiers.
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_nested_schema_name_parts(
    ctx: &SessionContext,
    name: &ObjectName,
    min_parts: usize,
) -> Option<Vec<String>> {
    if name.0.len() < min_parts {
        return None;
    }
    let parts = name
        .0
        .iter()
        .map(|part| part.as_ident().map(|ident| ident.value.clone()))
        .collect::<Option<Vec<_>>>()?;
    registered_ducklake_catalog_by_name(ctx, &parts[0]).ok()?;
    Some(parts)
}

/// Replaces the schema path in `name` by one identifier, keeping
/// `trailing_parts` object names after it. Returns whether `name` changed.
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn collapse_ducklake_nested_schema_name(
    ctx: &SessionContext,
    name: &mut ObjectName,
    trailing_parts: usize,
) -> bool {
    let Some(parts) = ducklake_nested_schema_name_parts(ctx, name, trailing_parts + 3) else {
        return false;
    };
    let schema_end = parts.len() - trailing_parts;
    let mut collapsed = vec![
        Ident::with_quote('"', parts[0].clone()),
        Ident::with_quote('"', parts[1..schema_end].join(".")),
    ];
    collapsed.extend(
        parts[schema_end..]
            .iter()
            .map(|part| Ident::with_quote('"', part.clone())),
    );
    *name = ObjectName::from(collapsed);
    true
}

/// Runs `CREATE SCHEMA` and `DROP SCHEMA` for DuckLake schemas that
/// DataFusion cannot name: nested schemas, addressed by path, and schemas
/// with a dot in their name. `DROP SCHEMA` is run here for every DuckLake
/// schema, because it also drops the schemas nested in the dropped one.
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn ducklake_schema_ddl_dataframe(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    // Only CREATE and DROP statements with a qualified name are parsed here.
    let starts_with = |keyword: &str| {
        sql.trim_start()
            .as_bytes()
            .get(..keyword.len())
            .is_some_and(|start| start.eq_ignore_ascii_case(keyword.as_bytes()))
    };
    if !(starts_with("create") || starts_with("drop")) || !sql.contains('.') {
        return Ok(None);
    }
    let Ok(DFStatement::Statement(statement)) =
        ctx.state().sql_to_statement(sql, &DFDialect::DuckDB)
    else {
        return Ok(None);
    };

    if let SQLStatement::CreateSchema {
        schema_name: datafusion::sql::sqlparser::ast::SchemaName::Simple(name),
        if_not_exists,
        ..
    } = statement.as_ref()
    {
        let Some(parts) = ducklake_nested_schema_name_parts(ctx, name, 2) else {
            return Ok(None);
        };
        if parts.len() > 2 {
            create_ducklake_nested_schema(ctx, &parts, *if_not_exists).await?;
            return Ok(Some(empty_dataframe(ctx)));
        }
        if !parts[1].contains('.') {
            return Ok(None);
        }
        // DataFusion reads the dot in a quoted schema name as a separator,
        // so a schema with such a name is registered directly.
        let Some(catalog) = ctx.catalog(&parts[0]) else {
            return Ok(None);
        };
        if catalog.schema(&parts[1]).is_some() {
            if *if_not_exists {
                return Ok(Some(empty_dataframe(ctx)));
            }
            return Err(DataFusionError::Plan(format!(
                "DuckLake schema {:?} already exists",
                parts[1]
            )));
        }
        catalog.register_schema(
            &parts[1],
            Arc::new(datafusion::catalog::MemorySchemaProvider::new()),
        )?;
        return Ok(Some(empty_dataframe(ctx)));
    }

    if let SQLStatement::Drop {
        object_type: ObjectType::Schema,
        names,
        if_exists,
        cascade,
        ..
    } = statement.as_ref()
    {
        // Dropping a schema also drops the schemas nested in it, and its
        // name may hold dots, so DuckLake schemas are dropped directly.
        let mut dropped = false;
        for name in names {
            let Some(parts) = ducklake_nested_schema_name_parts(ctx, name, 2) else {
                if dropped {
                    return Err(DataFusionError::NotImplemented(
                        "DROP SCHEMA with DuckLake and other schemas in one statement".into(),
                    ));
                }
                return Ok(None);
            };
            let schema_name = parts[1..].join(".");
            let Some(catalog) = ctx.catalog(&parts[0]) else {
                return Ok(None);
            };
            if catalog.deregister_schema(&schema_name, *cascade)?.is_none() && !*if_exists {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake schema {schema_name:?} does not exist"
                )));
            }
            dropped = true;
        }
        refresh_registered_ducklake_catalogs(ctx).await?;
        return Ok(Some(empty_dataframe(ctx)));
    }
    Ok(None)
}

/// Rewrites a statement that addresses tables in a nested schema by path to
/// the dotted schema name. Returns `None` when there is nothing to rewrite.
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_nested_schema_rewrite(ctx: &SessionContext, sql: &str) -> Option<String> {
    // A table in a nested schema is named by at least four parts.
    if sql.bytes().filter(|byte| *byte == b'.').count() < 3 {
        return None;
    }
    let Ok(DFStatement::Statement(mut statement)) =
        ctx.state().sql_to_statement(sql, &DFDialect::DuckDB)
    else {
        return None;
    };
    let mut rewritten = false;
    if let SQLStatement::Drop {
        object_type, names, ..
    } = statement.as_mut()
    {
        if *object_type == ObjectType::Schema {
            return None;
        }
        for name in names {
            rewritten |= collapse_ducklake_nested_schema_name(ctx, name, 1);
        }
    } else {
        let _ = datafusion::sql::sqlparser::ast::visit_relations_mut(
            statement.as_mut(),
            |name: &mut ObjectName| {
                rewritten |= collapse_ducklake_nested_schema_name(ctx, name, 1);
                std::ops::ControlFlow::<()>::Continue(())
            },
        );
    }
    rewritten.then(|| statement.to_string())
}

/// Creates the schema named by the last of `parts` in the schema named by
/// the parts between it and the catalog name, which comes first.
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn create_ducklake_nested_schema(
    ctx: &SessionContext,
    parts: &[String],
    if_not_exists: bool,
) -> Result<()> {
    let registered = registered_ducklake_catalog_by_name(ctx, &parts[0])?;
    if registered.snapshot.is_some() {
        return Err(DataFusionError::Plan(
            "cannot create a DuckLake schema through a snapshot-pinned catalog".into(),
        ));
    }
    if registered.read_only {
        return Err(DataFusionError::Plan(
            "cannot create a DuckLake schema in a read-only catalog".into(),
        ));
    }
    let backend = registered.backend;
    let version = backend
        .metadata()
        .await
        .and_then(|metadata| Ok(metadata.format_version()?))
        .map_err(ducklake_storage_to_df_err)?;
    if version < ducklake_catalog::DuckLakeVersion::V1_1 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake {version} does not support nested schemas"
        )));
    }

    let parent = parts[1..parts.len() - 1].join(".");
    let schema_name = &parts[parts.len() - 1];
    let latest = current_snapshot_id(backend.as_ref())
        .await
        .map_err(ducklake_storage_to_df_err)?;
    let schemas = backend
        .schemas_at(latest)
        .await
        .map_err(ducklake_storage_to_df_err)?;
    if !schemas.iter().any(|schema| schema.schema_name == parent) {
        return Err(DataFusionError::Plan(format!(
            "Schema with name {parent} does not exist"
        )));
    }
    let qualified_name = format!("{parent}.{schema_name}");
    if schemas
        .iter()
        .any(|schema| schema.schema_name == qualified_name)
    {
        if if_not_exists {
            return Ok(());
        }
        return Err(DataFusionError::Plan(format!(
            "DuckLake schema {qualified_name:?} already exists"
        )));
    }
    backend
        .commit_create_schema(ducklake_storage::CreateSchemaCommit {
            schema_name: schema_name.clone(),
            parent_schema: Some(parent),
            commit_message: "datafusion create schema".into(),
        })
        .await
        .map_err(ducklake_storage_to_df_err)?;
    refresh_registered_ducklake_catalogs(ctx).await
}
