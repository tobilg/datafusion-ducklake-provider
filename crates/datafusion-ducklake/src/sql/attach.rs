#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
#[derive(Debug, Clone)]
struct DuckLakeAttachStatement {
    catalog_name: String,
    location: String,
    or_replace: bool,
    if_not_exists: bool,
    options: DuckLakeAttachOptions,
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
#[derive(Debug, Clone)]
struct DuckLakeDetachStatement {
    catalog_name: String,
    if_exists: bool,
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DuckLakeAttachBackendKind {
    Sqlite,
    DuckDb,
    Postgres,
    Quack,
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
#[derive(Debug, Clone, Default)]
struct DuckLakeAttachOptions {
    backend: Option<DuckLakeAttachBackendKind>,
    type_ducklake: bool,
    read_only: bool,
    read_write: bool,
    create_if_not_exists: Option<bool>,
    data_path: Option<String>,
    override_data_path: bool,
    automatic_migration: bool,
    ducklake_version: Option<ducklake_catalog::DuckLakeVersion>,
    encrypted: Option<bool>,
    metadata_schema: Option<String>,
    metadata_catalog: Option<String>,
    metadata_path: Option<String>,
    token: Option<String>,
    ssl: Option<bool>,
    quack_commit_mode: Option<String>,
    busy_timeout_ms: Option<u64>,
    snapshot: Option<SnapshotSelector>,
    metadata_options: HashMap<String, String>,
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn ducklake_attach_detach_dataframe(
    ctx: &SessionContext,
    sql: &str,
) -> Result<Option<DataFrame>> {
    let trimmed = trim_sql_statement(sql);
    if !starts_with_keyword(trimmed, "attach") && !starts_with_keyword(trimmed, "detach") {
        return Ok(None);
    }
    if let Some(attach) = parse_ducklake_attach_statement(trimmed)? {
        attach_ducklake_catalog(ctx, attach).await?;
        return Ok(Some(empty_dataframe(ctx)));
    }
    if let Some(detach) = parse_ducklake_detach_statement(trimmed)? {
        detach_ducklake_catalog(ctx, detach)?;
        return Ok(Some(empty_dataframe(ctx)));
    }
    Ok(None)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn attach_ducklake_catalog(
    ctx: &SessionContext,
    attach: DuckLakeAttachStatement,
) -> Result<()> {
    if let Some(existing) = resolve_registered_catalog_name(ctx, &attach.catalog_name) {
        if attach.or_replace {
            detach_ducklake_catalog(
                ctx,
                DuckLakeDetachStatement {
                    catalog_name: existing,
                    if_exists: false,
                },
            )?;
        } else if attach.if_not_exists {
            return Ok(());
        } else {
            return Err(DataFusionError::Plan(format!(
                "catalog {existing:?} is already registered"
            )));
        }
    }

    let (kind, location) = ducklake_attach_backend(&attach)?;
    let connection_options = DuckLakeCatalogConnectionOptions {
        data_path_override: attach
            .options
            .data_path
            .as_ref()
            .filter(|_| attach.options.override_data_path)
            .map(|value| ducklake_store_data_path(value)),
        metadata_options: attach.options.metadata_options.clone(),
        busy_timeout_ms: attach.options.busy_timeout_ms,
    };
    let init_options = DuckLakeCatalogInitOptions {
        data_path: attach
            .options
            .data_path
            .as_ref()
            .map(|value| ducklake_store_data_path(value)),
        create_if_not_exists: attach
            .options
            .create_if_not_exists
            .unwrap_or(!attach.options.read_only),
        automatic_migration: attach.options.automatic_migration,
        ducklake_version: attach.options.ducklake_version,
        default_new_catalog_version: crate::config::ducklake_session_default_version(ctx)?,
        override_data_path: attach.options.override_data_path,
        encrypted: attach.options.encrypted,
        metadata_options: attach.options.metadata_options.clone(),
    };
    let catalog_options = DuckLakeCatalogOptions {
        read_only: attach.options.read_only || attach.options.snapshot.is_some(),
    };

    match kind {
        DuckLakeAttachBackendKind::Sqlite => {
            attach_sqlite_catalog(
                ctx,
                attach.catalog_name,
                location,
                connection_options,
                init_options,
                catalog_options,
                attach.options.snapshot,
            )
            .await
        }
        DuckLakeAttachBackendKind::DuckDb => {
            attach_duckdb_catalog(
                ctx,
                attach.catalog_name,
                location,
                connection_options,
                init_options,
                catalog_options,
                attach.options.metadata_schema,
                attach.options.snapshot,
            )
            .await
        }
        DuckLakeAttachBackendKind::Postgres => {
            attach_postgres_catalog(
                ctx,
                attach.catalog_name,
                location,
                connection_options,
                init_options,
                catalog_options,
                attach.options.metadata_schema,
                attach.options.snapshot,
            )
            .await
        }
        DuckLakeAttachBackendKind::Quack => {
            attach_quack_catalog(
                ctx,
                attach.catalog_name,
                location,
                connection_options,
                init_options,
                catalog_options,
                attach.options.metadata_catalog,
                attach.options.token,
                attach.options.ssl,
                attach.options.quack_commit_mode,
                attach.options.snapshot,
            )
            .await
        }
    }
}

#[cfg(all(
    any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ),
    feature = "sqlite"
))]
async fn attach_sqlite_catalog(
    ctx: &SessionContext,
    catalog_name: String,
    location: String,
    connection_options: DuckLakeCatalogConnectionOptions,
    init_options: DuckLakeCatalogInitOptions,
    catalog_options: DuckLakeCatalogOptions,
    snapshot: Option<SnapshotSelector>,
) -> Result<()> {
    let backend =
        Arc::new(SqliteCatalog::new(location).with_connection_options(connection_options));
    backend
        .initialize_ducklake(init_options)
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    register_ducklake_backend(ctx, catalog_name, backend, catalog_options, snapshot).await
}

#[cfg(all(
    any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ),
    not(feature = "sqlite")
))]
async fn attach_sqlite_catalog(
    _ctx: &SessionContext,
    _catalog_name: String,
    _location: String,
    _connection_options: DuckLakeCatalogConnectionOptions,
    _init_options: DuckLakeCatalogInitOptions,
    _catalog_options: DuckLakeCatalogOptions,
    _snapshot: Option<SnapshotSelector>,
) -> Result<()> {
    Err(DataFusionError::Plan(
        "DuckLake SQLite backend is not enabled in this build".into(),
    ))
}

#[cfg(all(
    any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ),
    feature = "duckdb"
))]
async fn attach_duckdb_catalog(
    ctx: &SessionContext,
    catalog_name: String,
    location: String,
    connection_options: DuckLakeCatalogConnectionOptions,
    init_options: DuckLakeCatalogInitOptions,
    catalog_options: DuckLakeCatalogOptions,
    metadata_schema: Option<String>,
    snapshot: Option<SnapshotSelector>,
) -> Result<()> {
    let backend = match metadata_schema {
        Some(schema) => {
            ducklake_storage::duckdb_file::DuckDbCatalog::with_metadata_schema(location, schema)
        }
        None => ducklake_storage::duckdb_file::DuckDbCatalog::new(location),
    }
    .with_connection_options(connection_options);
    let backend = Arc::new(backend);
    backend
        .initialize_ducklake(init_options)
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    register_ducklake_backend(ctx, catalog_name, backend, catalog_options, snapshot).await
}

#[cfg(all(
    any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ),
    not(feature = "duckdb")
))]
#[allow(clippy::too_many_arguments)]
async fn attach_duckdb_catalog(
    _ctx: &SessionContext,
    _catalog_name: String,
    _location: String,
    _connection_options: DuckLakeCatalogConnectionOptions,
    _init_options: DuckLakeCatalogInitOptions,
    _catalog_options: DuckLakeCatalogOptions,
    _metadata_schema: Option<String>,
    _snapshot: Option<SnapshotSelector>,
) -> Result<()> {
    Err(DataFusionError::Plan(
        "DuckLake DuckDB-file backend is not enabled in this build".into(),
    ))
}

#[cfg(all(
    any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ),
    feature = "postgres"
))]
async fn attach_postgres_catalog(
    ctx: &SessionContext,
    catalog_name: String,
    location: String,
    connection_options: DuckLakeCatalogConnectionOptions,
    init_options: DuckLakeCatalogInitOptions,
    catalog_options: DuckLakeCatalogOptions,
    metadata_schema: Option<String>,
    snapshot: Option<SnapshotSelector>,
) -> Result<()> {
    let backend = match metadata_schema {
        Some(schema) => {
            ducklake_storage::postgres::PostgresCatalog::with_metadata_schema(location, schema)
        }
        None => ducklake_storage::postgres::PostgresCatalog::new(location),
    }
    .with_connection_options(connection_options);
    let backend = Arc::new(backend);
    backend
        .initialize_ducklake(init_options)
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    register_ducklake_backend(ctx, catalog_name, backend, catalog_options, snapshot).await
}

#[cfg(all(
    any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ),
    not(feature = "postgres")
))]
#[allow(clippy::too_many_arguments)]
async fn attach_postgres_catalog(
    _ctx: &SessionContext,
    _catalog_name: String,
    _location: String,
    _connection_options: DuckLakeCatalogConnectionOptions,
    _init_options: DuckLakeCatalogInitOptions,
    _catalog_options: DuckLakeCatalogOptions,
    _metadata_schema: Option<String>,
    _snapshot: Option<SnapshotSelector>,
) -> Result<()> {
    Err(DataFusionError::Plan(
        "DuckLake Postgres backend is not enabled in this build".into(),
    ))
}

#[cfg(all(
    any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ),
    feature = "quack"
))]
async fn attach_quack_catalog(
    ctx: &SessionContext,
    catalog_name: String,
    location: String,
    connection_options: DuckLakeCatalogConnectionOptions,
    init_options: DuckLakeCatalogInitOptions,
    catalog_options: DuckLakeCatalogOptions,
    metadata_catalog: Option<String>,
    token: Option<String>,
    ssl: Option<bool>,
    quack_commit_mode: Option<String>,
    snapshot: Option<SnapshotSelector>,
) -> Result<()> {
    let token = token.ok_or_else(|| {
        DataFusionError::Plan("DuckLake Quack ATTACH requires TOKEN or AUTH_TOKEN".into())
    })?;
    let mut backend = match ssl {
        Some(ssl) => ducklake_storage::quack::QuackCatalog::try_new_with_ssl(location, token, ssl),
        None => ducklake_storage::quack::QuackCatalog::try_new(location, token),
    }
    .map_err(|err| DataFusionError::External(Box::new(err)))?;
    if let Some(metadata_catalog) = metadata_catalog {
        backend = backend
            .with_metadata_catalog(metadata_catalog)
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
    }
    if let Some(quack_commit_mode) = quack_commit_mode {
        let mode = quack_commit_mode.parse().map_err(|err| {
            DataFusionError::Plan(format!("Invalid DuckLake Quack commit mode: {err}"))
        })?;
        backend = backend.with_commit_mode(mode);
    }
    let backend = Arc::new(backend.with_connection_options(connection_options));
    backend
        .initialize_ducklake(init_options)
        .await
        .map_err(|err| DataFusionError::External(Box::new(err)))?;
    register_ducklake_backend(ctx, catalog_name, backend, catalog_options, snapshot).await
}

#[cfg(all(
    any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ),
    not(feature = "quack")
))]
#[allow(clippy::too_many_arguments)]
async fn attach_quack_catalog(
    _ctx: &SessionContext,
    _catalog_name: String,
    _location: String,
    _connection_options: DuckLakeCatalogConnectionOptions,
    _init_options: DuckLakeCatalogInitOptions,
    _catalog_options: DuckLakeCatalogOptions,
    _metadata_catalog: Option<String>,
    _token: Option<String>,
    _ssl: Option<bool>,
    _quack_commit_mode: Option<String>,
    _snapshot: Option<SnapshotSelector>,
) -> Result<()> {
    Err(DataFusionError::Plan(
        "DuckLake Quack backend is not enabled in this build".into(),
    ))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
async fn register_ducklake_backend<B>(
    ctx: &SessionContext,
    catalog_name: String,
    backend: Arc<B>,
    catalog_options: DuckLakeCatalogOptions,
    snapshot: Option<SnapshotSelector>,
) -> Result<()>
where
    B: CatalogBackend + 'static,
{
    if let Some(snapshot) = snapshot {
        register_ducklake_catalog_at_snapshot_with_options(
            ctx,
            catalog_name,
            backend,
            snapshot,
            catalog_options,
        )
        .await?;
    } else {
        register_ducklake_catalog_with_options(ctx, catalog_name, backend, catalog_options).await?;
    }
    Ok(())
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn detach_ducklake_catalog(ctx: &SessionContext, detach: DuckLakeDetachStatement) -> Result<()> {
    let Some(catalog_name) = resolve_registered_catalog_name(ctx, &detach.catalog_name) else {
        if detach.if_exists {
            return Ok(());
        }
        return Err(DataFusionError::Plan(format!(
            "DuckLake catalog {:?} not found",
            detach.catalog_name
        )));
    };
    let Some(catalog) = ctx.catalog(&catalog_name) else {
        if detach.if_exists {
            return Ok(());
        }
        return Err(DataFusionError::Plan(format!(
            "DuckLake catalog {catalog_name:?} not found"
        )));
    };
    if !is_ducklake_catalog_provider(catalog.as_ref()) {
        return Err(DataFusionError::Plan(format!(
            "catalog {catalog_name:?} is not a DuckLake catalog"
        )));
    }
    let state = ctx.state();
    let catalog_list = Arc::clone(state.catalog_list());
    let Some(memory) = catalog_list.downcast_ref::<MemoryCatalogProviderList>() else {
        return Err(DataFusionError::NotImplemented(
            "DuckLake DETACH requires DataFusion's MemoryCatalogProviderList; custom catalog lists cannot be mutated through ducklake_sql yet".into(),
        ));
    };
    memory.catalogs.remove(&catalog_name);
    Ok(())
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn is_ducklake_catalog_provider(catalog: &dyn datafusion::catalog::CatalogProvider) -> bool {
    #[cfg(feature = "sqlite")]
    if catalog
        .downcast_ref::<DuckLakeCatalog<SqliteCatalog>>()
        .is_some()
    {
        return true;
    }
    #[cfg(feature = "duckdb")]
    if catalog
        .downcast_ref::<DuckLakeCatalog<ducklake_storage::duckdb_file::DuckDbCatalog>>()
        .is_some()
    {
        return true;
    }
    #[cfg(feature = "postgres")]
    if catalog
        .downcast_ref::<DuckLakeCatalog<ducklake_storage::postgres::PostgresCatalog>>()
        .is_some()
    {
        return true;
    }
    #[cfg(feature = "quack")]
    if catalog
        .downcast_ref::<DuckLakeCatalog<ducklake_storage::quack::QuackCatalog>>()
        .is_some()
    {
        return true;
    }
    false
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_attach_backend(
    attach: &DuckLakeAttachStatement,
) -> Result<(DuckLakeAttachBackendKind, String)> {
    let raw_location = attach
        .options
        .metadata_path
        .as_deref()
        .unwrap_or(&attach.location);
    if let Some(rest) = raw_location.strip_prefix("ducklake:") {
        return ducklake_attach_backend_from_ducklake_uri(rest, attach);
    }
    if attach.options.type_ducklake {
        return Ok((
            attach
                .options
                .backend
                .unwrap_or(DuckLakeAttachBackendKind::DuckDb),
            raw_location.to_string(),
        ));
    }
    Ok((
        attach
            .options
            .backend
            .unwrap_or(DuckLakeAttachBackendKind::DuckDb),
        raw_location.to_string(),
    ))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn ducklake_attach_backend_from_ducklake_uri(
    rest: &str,
    attach: &DuckLakeAttachStatement,
) -> Result<(DuckLakeAttachBackendKind, String)> {
    for (prefix, kind) in [
        ("sqlite:", DuckLakeAttachBackendKind::Sqlite),
        ("duckdb:", DuckLakeAttachBackendKind::DuckDb),
        ("postgres:", DuckLakeAttachBackendKind::Postgres),
        ("quack:", DuckLakeAttachBackendKind::Quack),
    ] {
        if let Some(location) = rest.strip_prefix(prefix) {
            return Ok((attach.options.backend.unwrap_or(kind), location.to_string()));
        }
    }
    if rest.is_empty() {
        return Err(DataFusionError::NotImplemented(
            "DuckLake secret-backed ATTACH is not implemented; pass an explicit ducklake:<backend>:<path> URI or METADATA_PATH".into(),
        ));
    }
    if looks_like_explicit_path(rest) {
        return Ok((
            attach
                .options
                .backend
                .unwrap_or(DuckLakeAttachBackendKind::DuckDb),
            rest.to_string(),
        ));
    }
    Err(DataFusionError::NotImplemented(format!(
        "DuckLake secret-backed ATTACH for secret {rest:?} is not implemented; use ducklake:duckdb:{rest} if this is a DuckDB metadata path"
    )))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn looks_like_explicit_path(value: &str) -> bool {
    value.starts_with('/')
        || value.starts_with('.')
        || value.starts_with('~')
        || value.starts_with("file:")
        || value.contains('/')
        || value.contains('\\')
        || value.ends_with(".ducklake")
        || value.ends_with(".duckdb")
        || value.ends_with(".sqlite")
        || value.ends_with(".db")
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn parse_ducklake_attach_statement(sql: &str) -> Result<Option<DuckLakeAttachStatement>> {
    let Some(mut rest) = strip_keyword(sql, "attach") else {
        return Ok(None);
    };
    let mut or_replace = false;
    let mut if_not_exists = false;
    if let Some(after_or) = strip_keyword(rest, "or")
        && let Some(after_replace) = strip_keyword(after_or, "replace")
    {
        or_replace = true;
        rest = after_replace;
    }
    if let Some(after_if) = strip_keyword(rest, "if")
        && let Some(after_not) = strip_keyword(after_if, "not")
        && let Some(after_exists) = strip_keyword(after_not, "exists")
    {
        if_not_exists = true;
        rest = after_exists;
    }
    if let Some(after_database) = strip_keyword(rest, "database") {
        rest = after_database;
    }
    let Some((location, after_location)) = read_sql_value_token(rest) else {
        return Err(DataFusionError::Plan(
            "DuckLake ATTACH expects a metadata path string".into(),
        ));
    };
    let mut rest = after_location.trim_start();
    let mut options = DuckLakeAttachOptions::default();
    if let Some((option_body, after_options)) = read_parenthesized(rest)? {
        parse_attach_options(option_body, &mut options)?;
        rest = after_options.trim_start();
    }
    let Some(after_as) = strip_keyword(rest, "as") else {
        return Ok(None);
    };
    let Some((catalog_name, after_name)) = read_sql_identifier_token(after_as) else {
        return Err(DataFusionError::Plan(
            "DuckLake ATTACH expects AS <catalog_name>".into(),
        ));
    };
    let mut rest = after_name.trim_start();
    if let Some((option_body, after_options)) = read_parenthesized(rest)? {
        parse_attach_options(option_body, &mut options)?;
        rest = after_options.trim_start();
    }
    if !rest.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake ATTACH has unsupported trailing SQL: {rest}"
        )));
    }
    finalize_attach_options(&mut options)?;
    if !location.starts_with("ducklake:") && !options.type_ducklake {
        return Ok(None);
    }
    Ok(Some(DuckLakeAttachStatement {
        catalog_name,
        location,
        or_replace,
        if_not_exists,
        options,
    }))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn parse_ducklake_detach_statement(sql: &str) -> Result<Option<DuckLakeDetachStatement>> {
    let Some(mut rest) = strip_keyword(sql, "detach") else {
        return Ok(None);
    };
    let mut if_exists = false;
    if let Some(after_if) = strip_keyword(rest, "if")
        && let Some(after_exists) = strip_keyword(after_if, "exists")
    {
        if_exists = true;
        rest = after_exists;
    }
    if let Some(after_database) = strip_keyword(rest, "database") {
        rest = after_database;
    }
    let Some((catalog_name, after_name)) = read_sql_identifier_token(rest) else {
        return Err(DataFusionError::Plan(
            "DuckLake DETACH expects a catalog name".into(),
        ));
    };
    let rest = after_name.trim_start();
    if !rest.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake DETACH has unsupported trailing SQL: {rest}"
        )));
    }
    Ok(Some(DuckLakeDetachStatement {
        catalog_name,
        if_exists,
    }))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn finalize_attach_options(options: &mut DuckLakeAttachOptions) -> Result<()> {
    if options.snapshot.is_some() {
        if options.read_write {
            return Err(DataFusionError::Plan(
                "SNAPSHOT_VERSION / SNAPSHOT_TIME can only be used in read-only mode".into(),
            ));
        }
        options.read_only = true;
    }
    Ok(())
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn parse_attach_options(raw: &str, options: &mut DuckLakeAttachOptions) -> Result<()> {
    for option in split_attach_top_level_commas(raw) {
        let option = option.trim();
        if option.is_empty() {
            continue;
        }
        if option.eq_ignore_ascii_case("read_only") {
            options.read_only = true;
            continue;
        }
        if option.eq_ignore_ascii_case("read_write") {
            options.read_write = true;
            options.read_only = false;
            continue;
        }
        let Some((name, rest)) = read_sql_identifier_token(option) else {
            return Err(DataFusionError::Plan(format!(
                "DuckLake ATTACH option {option:?} is invalid"
            )));
        };
        let rest = rest
            .trim_start()
            .strip_prefix('=')
            .unwrap_or(rest)
            .trim_start();
        let value = read_attach_option_value(rest).ok_or_else(|| {
            DataFusionError::Plan(format!("DuckLake ATTACH option {name} requires a value"))
        })?;
        apply_attach_option(options, &name, value)?;
    }
    Ok(())
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn apply_attach_option(
    options: &mut DuckLakeAttachOptions,
    name: &str,
    value: String,
) -> Result<()> {
    let key = name.to_ascii_lowercase();
    match key.as_str() {
        "type" => {
            if !value.eq_ignore_ascii_case("ducklake") {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake ATTACH only supports TYPE ducklake, got {value:?}"
                )));
            }
            options.type_ducklake = true;
        }
        "data_path" => options.data_path = Some(value),
        "override_data_path" => options.override_data_path = parse_attach_bool(&value, name)?,
        "create_if_not_exists" => {
            options.create_if_not_exists = Some(parse_attach_bool(&value, name)?)
        }
        "automatic_migration" => options.automatic_migration = parse_attach_bool(&value, name)?,
        "ducklake_version" => {
            options.ducklake_version = Some(crate::config::parse_ducklake_version(
                &value,
                "ATTACH option DUCKLAKE_VERSION",
            )?)
        }
        "encrypted" => options.encrypted = Some(parse_attach_bool(&value, name)?),
        "metadata_schema" => options.metadata_schema = Some(value),
        "metadata_catalog" => options.metadata_catalog = Some(value),
        "metadata_path" => options.metadata_path = Some(value),
        "metadata_parameters" => {
            return Err(DataFusionError::NotImplemented(
                "DuckLake ATTACH METADATA_PARAMETERS map syntax is not implemented; use META_* options where supported".into(),
            ));
        }
        "backend" | "catalog_type" => options.backend = Some(parse_attach_backend_kind(&value)?),
        "token" | "auth_token" => options.token = Some(value),
        "ssl" => options.ssl = Some(parse_attach_bool(&value, name)?),
        "quack_commit_mode" | "commit_mode" => options.quack_commit_mode = Some(value),
        "busy_timeout" => options.busy_timeout_ms = Some(parse_attach_u64(&value, name)?),
        "snapshot_version" => {
            let version = parse_attach_i64(&value, name)?;
            options.snapshot = Some(SnapshotSelector::Version(SnapshotId(version)));
        }
        "snapshot_time" => {
            let micros = parse_timestamp_micros(&value, name)?;
            options.snapshot = Some(SnapshotSelector::AsOf(micros));
        }
        "data_inlining_row_limit" | "write_deletion_vectors" => {
            options.metadata_options.insert(key, value);
        }
        other if other.starts_with("meta_") => {
            options.metadata_options.insert(other.to_string(), value);
        }
        other => {
            return Err(DataFusionError::NotImplemented(format!(
                "DuckLake ATTACH option {other:?} is not supported yet"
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
fn parse_attach_backend_kind(value: &str) -> Result<DuckLakeAttachBackendKind> {
    match value.to_ascii_lowercase().as_str() {
        "sqlite" => Ok(DuckLakeAttachBackendKind::Sqlite),
        "duckdb" | "duckdb_file" | "duckdb-file" => Ok(DuckLakeAttachBackendKind::DuckDb),
        "postgres" | "postgresql" => Ok(DuckLakeAttachBackendKind::Postgres),
        "quack" | "duckdb-quack" | "duckdb_quack" => Ok(DuckLakeAttachBackendKind::Quack),
        other => Err(DataFusionError::Plan(format!(
            "DuckLake ATTACH backend {other:?} is not supported"
        ))),
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn parse_attach_bool(value: &str, option_name: &str) -> Result<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(DataFusionError::Plan(format!(
            "DuckLake ATTACH option {option_name} expects a boolean value"
        ))),
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn parse_attach_i64(value: &str, option_name: &str) -> Result<i64> {
    value.parse::<i64>().map_err(|err| {
        DataFusionError::Plan(format!(
            "DuckLake ATTACH option {option_name} expects an integer: {err}"
        ))
    })
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn parse_attach_u64(value: &str, option_name: &str) -> Result<u64> {
    value.parse::<u64>().map_err(|err| {
        DataFusionError::Plan(format!(
            "DuckLake ATTACH option {option_name} expects a non-negative integer: {err}"
        ))
    })
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn read_attach_option_value(raw: &str) -> Option<String> {
    let (value, rest) = read_sql_value_token(raw)?;
    if rest.trim().is_empty() {
        Some(value)
    } else {
        None
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn resolve_registered_catalog_name(ctx: &SessionContext, requested: &str) -> Option<String> {
    ctx.catalog_names()
        .into_iter()
        .find(|name| name == requested || name.eq_ignore_ascii_case(requested))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn trim_sql_statement(sql: &str) -> &str {
    let trimmed = sql.trim();
    trimmed.strip_suffix(';').unwrap_or(trimmed).trim()
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn starts_with_keyword(raw: &str, keyword: &str) -> bool {
    strip_keyword(raw, keyword).is_some()
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn read_parenthesized(raw: &str) -> Result<Option<(&str, &str)>> {
    let raw = raw.trim_start();
    if !raw.starts_with('(') {
        return Ok(None);
    }
    let mut in_string = false;
    let mut depth = 0_i32;
    let mut cursor = 0;
    let bytes = raw.as_bytes();
    while cursor < raw.len() {
        let byte = bytes[cursor];
        if in_string {
            if byte == b'\'' {
                if bytes.get(cursor + 1) == Some(&b'\'') {
                    cursor += 2;
                    continue;
                }
                in_string = false;
            }
            cursor += 1;
            continue;
        }
        match byte {
            b'\'' => {
                in_string = true;
                cursor += 1;
            }
            b'(' => {
                depth += 1;
                cursor += 1;
            }
            b')' => {
                depth -= 1;
                if depth == 0 {
                    return Ok(Some((&raw[1..cursor], &raw[cursor + 1..])));
                }
                cursor += 1;
            }
            _ => cursor += 1,
        }
    }
    Err(DataFusionError::Plan(
        "DuckLake ATTACH option list is missing ')'".into(),
    ))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn split_attach_top_level_commas(raw: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut cursor = 0;
    let mut in_string = false;
    let bytes = raw.as_bytes();
    while cursor < raw.len() {
        let byte = bytes[cursor];
        if in_string {
            if byte == b'\'' {
                if bytes.get(cursor + 1) == Some(&b'\'') {
                    cursor += 2;
                    continue;
                }
                in_string = false;
            }
            cursor += 1;
            continue;
        }
        match byte {
            b'\'' => {
                in_string = true;
                cursor += 1;
            }
            b',' => {
                out.push(&raw[start..cursor]);
                cursor += 1;
                start = cursor;
            }
            _ => cursor += 1,
        }
    }
    out.push(&raw[start..]);
    out
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn read_sql_value_token(raw: &str) -> Option<(String, &str)> {
    let raw = raw.trim_start();
    if raw.is_empty() {
        return None;
    }
    if let Some(rest) = raw.strip_prefix('\'') {
        let mut value = String::new();
        let mut cursor = 0;
        let bytes = rest.as_bytes();
        while cursor < rest.len() {
            if bytes[cursor] == b'\'' {
                if bytes.get(cursor + 1) == Some(&b'\'') {
                    value.push('\'');
                    cursor += 2;
                    continue;
                }
                return Some((value, &rest[cursor + 1..]));
            }
            let ch = rest[cursor..].chars().next()?;
            value.push(ch);
            cursor += ch.len_utf8();
        }
        return None;
    }
    if let Some((identifier, rest)) = read_sql_identifier_token(raw) {
        return Some((identifier, rest));
    }
    let end = raw.find(char::is_whitespace).unwrap_or(raw.len());
    Some((raw[..end].to_string(), &raw[end..]))
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
fn read_sql_identifier_token(raw: &str) -> Option<(String, &str)> {
    let raw = raw.trim_start();
    if raw.is_empty() {
        return None;
    }
    if let Some(rest) = raw.strip_prefix('"') {
        let mut value = String::new();
        let mut cursor = 0;
        let bytes = rest.as_bytes();
        while cursor < rest.len() {
            if bytes[cursor] == b'"' {
                if bytes.get(cursor + 1) == Some(&b'"') {
                    value.push('"');
                    cursor += 2;
                    continue;
                }
                return Some((value, &rest[cursor + 1..]));
            }
            let ch = rest[cursor..].chars().next()?;
            value.push(ch);
            cursor += ch.len_utf8();
        }
        return None;
    }
    let mut end = 0;
    for (index, ch) in raw.char_indices() {
        if index == 0 {
            if !(ch == '_' || ch.is_ascii_alphabetic()) {
                return None;
            }
            end = ch.len_utf8();
            continue;
        }
        if ch == '_' || ch.is_ascii_alphanumeric() {
            end = index + ch.len_utf8();
        } else {
            break;
        }
    }
    Some((raw[..end].to_string(), &raw[end..]))
}
