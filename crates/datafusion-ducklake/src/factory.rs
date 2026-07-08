use std::collections::HashMap;
use std::fmt::{self, Debug};
use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::{
    Session, TableFunctionArgs, TableFunctionImpl, TableProvider, TableProviderFactory,
};
use datafusion::common::{ScalarValue, not_impl_err};
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::logical_expr::{CreateExternalTable, Expr};
use datafusion::object_store::{ObjectStore, local::LocalFileSystem, parse_url_opts};
use datafusion::prelude::SessionContext;
use ducklake_catalog::{SnapshotId, SnapshotSelector};
use ducklake_storage::CatalogBackend;
#[cfg(feature = "duckdb")]
use ducklake_storage::duckdb_file::DuckDbCatalog;
#[cfg(feature = "postgres")]
use ducklake_storage::postgres::PostgresCatalog;
#[cfg(feature = "quack")]
use ducklake_storage::quack::{QuackCatalog, QuackCommitMode};
#[cfg(feature = "sqlite")]
use ducklake_storage::sqlite::SqliteCatalog;

use crate::DuckLakeTable;
use crate::planner::register_ducklake_virtual_column_analyzer;

#[derive(Default)]
pub struct DuckLakeTableFactory;

impl Debug for DuckLakeTableFactory {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DuckLakeTableFactory").finish()
    }
}

#[async_trait]
impl TableProviderFactory for DuckLakeTableFactory {
    async fn create(
        &self,
        state: &dyn Session,
        cmd: &CreateExternalTable,
    ) -> Result<Arc<dyn TableProvider>> {
        if !cmd.file_type.eq_ignore_ascii_case("ducklake") {
            return not_impl_err!(
                "DuckLakeTableFactory cannot create {} external tables",
                cmd.file_type
            );
        }
        register_object_store_from_options(state, &cmd.options)?;

        let schema_name = cmd
            .options
            .get("schema")
            .cloned()
            .or_else(|| cmd.name.schema().map(ToOwned::to_owned))
            .unwrap_or_else(|| "main".to_string());
        let table_name = cmd
            .options
            .get("table")
            .cloned()
            .unwrap_or_else(|| cmd.name.table().to_string());
        let snapshot = parse_snapshot_selector(&cmd.options)?;
        let include_virtual_columns = parse_virtual_columns_option(&cmd.options)?;
        let backend = cmd
            .options
            .get("backend")
            .map(|backend| backend.to_ascii_lowercase())
            .unwrap_or_else(default_backend_kind);
        create_table_from_config(DuckLakeTableConfig {
            backend,
            location: cmd.location.clone(),
            #[cfg(any(feature = "duckdb", feature = "postgres", feature = "quack"))]
            options: cmd.options.clone(),
            schema_name,
            table_name,
            snapshot,
            include_virtual_columns,
        })
        .await
    }
}

#[derive(Clone)]
struct DuckLakeTableConfig {
    backend: String,
    location: String,
    #[cfg(any(feature = "duckdb", feature = "postgres", feature = "quack"))]
    options: HashMap<String, String>,
    schema_name: String,
    table_name: String,
    snapshot: Option<SnapshotSelector>,
    include_virtual_columns: bool,
}

async fn create_table_from_config(config: DuckLakeTableConfig) -> Result<Arc<dyn TableProvider>> {
    match config.backend.as_str() {
        #[cfg(feature = "sqlite")]
        "sqlite" => {
            let backend = Arc::new(SqliteCatalog::new(config.location));
            create_ducklake_table_provider(
                backend,
                config.schema_name,
                config.table_name,
                config.snapshot,
                config.include_virtual_columns,
            )
            .await
        }
        #[cfg(feature = "duckdb")]
        "duckdb" | "duckdb-file" | "duckdb_file" => {
            let backend = if let Some(metadata_schema) = config.options.get("metadata_schema") {
                Arc::new(DuckDbCatalog::with_metadata_schema(
                    config.location,
                    metadata_schema.clone(),
                ))
            } else {
                Arc::new(DuckDbCatalog::new(config.location))
            };
            create_ducklake_table_provider(
                backend,
                config.schema_name,
                config.table_name,
                config.snapshot,
                config.include_virtual_columns,
            )
            .await
        }
        #[cfg(feature = "postgres")]
        "postgres" | "postgresql" => {
            let metadata_schema = config
                .options
                .get("metadata_schema")
                .cloned()
                .unwrap_or_else(|| "ducklake_metadata".to_string());
            let backend = Arc::new(PostgresCatalog::with_metadata_schema(
                config.location,
                metadata_schema,
            ));
            create_ducklake_table_provider(
                backend,
                config.schema_name,
                config.table_name,
                config.snapshot,
                config.include_virtual_columns,
            )
            .await
        }
        #[cfg(feature = "quack")]
        "quack" | "duckdb-quack" | "duckdb_quack" => {
            let token = config
                .options
                .get("token")
                .or_else(|| config.options.get("auth_token"))
                .cloned()
                .ok_or_else(|| {
                    DataFusionError::Plan(
                        "DuckLake Quack backend requires token or auth_token".into(),
                    )
                })?;
            let ssl = parse_quack_ssl_option(&config.options)?;
            let mut backend = match ssl {
                Some(ssl) => QuackCatalog::try_new_with_ssl(config.location, token, ssl),
                None => QuackCatalog::try_new(config.location, token),
            }
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
            if let Some(metadata_catalog) = config
                .options
                .get("metadata_catalog")
                .or_else(|| config.options.get("metadata_schema"))
            {
                backend = backend
                    .with_metadata_catalog(metadata_catalog.clone())
                    .map_err(|err| DataFusionError::External(Box::new(err)))?;
            }
            if let Some(commit_mode) = config
                .options
                .get("quack_commit_mode")
                .or_else(|| config.options.get("commit_mode"))
            {
                let mode = commit_mode.parse::<QuackCommitMode>().map_err(|err| {
                    DataFusionError::Plan(format!("Invalid DuckLake Quack commit mode: {err}"))
                })?;
                backend = backend.with_commit_mode(mode);
            }
            let backend = Arc::new(backend);
            create_ducklake_table_provider(
                backend,
                config.schema_name,
                config.table_name,
                config.snapshot,
                config.include_virtual_columns,
            )
            .await
        }
        other => Err(DataFusionError::Plan(format!(
            "DuckLake backend {other:?} is not enabled in this build"
        ))),
    }
}

async fn create_ducklake_table_provider<B: CatalogBackend + 'static>(
    backend: Arc<B>,
    schema_name: String,
    table_name: String,
    snapshot: Option<SnapshotSelector>,
    include_virtual_columns: bool,
) -> Result<Arc<dyn TableProvider>> {
    let table = if include_virtual_columns {
        DuckLakeTable::try_new_with_virtual_columns(backend, schema_name, table_name, snapshot)
            .await?
    } else {
        DuckLakeTable::try_new(backend, schema_name, table_name, snapshot).await?
    };
    Ok(Arc::new(table))
}

#[derive(Clone, Default)]
pub struct DuckLakeTableFunction {
    options: HashMap<String, String>,
}

impl DuckLakeTableFunction {
    pub fn new(options: HashMap<String, String>) -> Self {
        Self { options }
    }
}

impl Debug for DuckLakeTableFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let option_keys: Vec<_> = self.options.keys().collect();
        f.debug_struct("DuckLakeTableFunction")
            .field("option_keys", &option_keys)
            .finish()
    }
}

impl TableFunctionImpl for DuckLakeTableFunction {
    fn call_with_args(&self, args: TableFunctionArgs) -> Result<Arc<dyn TableProvider>> {
        register_object_store_from_options(args.session(), &self.options)?;
        let call = parse_ducklake_table_function_args(args.exprs())?;
        let backend = self
            .options
            .get("backend")
            .map(|backend| backend.to_ascii_lowercase())
            .unwrap_or_else(default_backend_kind);
        let include_virtual_columns = parse_virtual_columns_option(&self.options)?;

        create_table_provider_blocking(DuckLakeTableConfig {
            backend,
            location: call.location,
            #[cfg(any(feature = "duckdb", feature = "postgres", feature = "quack"))]
            options: self.options.clone(),
            schema_name: call.schema_name,
            table_name: call.table_name,
            snapshot: call.snapshot,
            include_virtual_columns,
        })
    }
}

pub fn register_ducklake_table_function(
    ctx: &SessionContext,
    name: &str,
    options: HashMap<String, String>,
) {
    if parse_virtual_columns_option(&options).unwrap_or(false) {
        register_ducklake_virtual_column_analyzer(ctx);
    }
    ctx.register_udtf(name, Arc::new(DuckLakeTableFunction::new(options)));
}

struct DuckLakeTableFunctionCall {
    location: String,
    schema_name: String,
    table_name: String,
    snapshot: Option<SnapshotSelector>,
}

fn parse_ducklake_table_function_args(exprs: &[Expr]) -> Result<DuckLakeTableFunctionCall> {
    match exprs.len() {
        2 => Ok(DuckLakeTableFunctionCall {
            location: literal_string(&exprs[0], 1)?,
            schema_name: "main".to_string(),
            table_name: literal_string(&exprs[1], 2)?,
            snapshot: None,
        }),
        3 => Ok(DuckLakeTableFunctionCall {
            location: literal_string(&exprs[0], 1)?,
            schema_name: literal_string(&exprs[1], 2)?,
            table_name: literal_string(&exprs[2], 3)?,
            snapshot: None,
        }),
        4 => Ok(DuckLakeTableFunctionCall {
            location: literal_string(&exprs[0], 1)?,
            schema_name: "main".to_string(),
            table_name: literal_string(&exprs[1], 2)?,
            snapshot: Some(parse_table_function_snapshot(&exprs[2], &exprs[3], 3, 4)?),
        }),
        5 => Ok(DuckLakeTableFunctionCall {
            location: literal_string(&exprs[0], 1)?,
            schema_name: literal_string(&exprs[1], 2)?,
            table_name: literal_string(&exprs[2], 3)?,
            snapshot: Some(parse_table_function_snapshot(&exprs[3], &exprs[4], 4, 5)?),
        }),
        _ => Err(DataFusionError::Plan(
            "ducklake_scan requires 2, 3, 4, or 5 literal arguments".into(),
        )),
    }
}

fn parse_table_function_snapshot(
    selector_expr: &Expr,
    value_expr: &Expr,
    selector_arg: usize,
    value_arg: usize,
) -> Result<SnapshotSelector> {
    let selector = literal_string(selector_expr, selector_arg)?;
    match selector.to_ascii_lowercase().as_str() {
        "version" | "snapshot_version" => Ok(SnapshotSelector::Version(SnapshotId(literal_i64(
            value_expr,
            value_arg,
            "snapshot version",
        )?))),
        "timestamp" | "snapshot_timestamp" | "as_of" => Ok(SnapshotSelector::AsOf(
            literal_timestamp_micros(value_expr, value_arg)?,
        )),
        other => Err(DataFusionError::Plan(format!(
            "unsupported ducklake_scan snapshot selector {other:?}; expected version or timestamp"
        ))),
    }
}

fn literal_string(expr: &Expr, arg_index: usize) -> Result<String> {
    match expr {
        Expr::Literal(ScalarValue::Utf8(Some(value)), _)
        | Expr::Literal(ScalarValue::Utf8View(Some(value)), _)
        | Expr::Literal(ScalarValue::LargeUtf8(Some(value)), _) => Ok(value.clone()),
        Expr::Literal(scalar, _) => Err(DataFusionError::Plan(format!(
            "ducklake_scan argument #{arg_index} must be a non-null string literal, got {:?}",
            scalar.data_type()
        ))),
        _ => Err(DataFusionError::Plan(format!(
            "ducklake_scan argument #{arg_index} must be a literal"
        ))),
    }
}

fn literal_timestamp_micros(expr: &Expr, arg_index: usize) -> Result<i64> {
    match expr {
        Expr::Literal(ScalarValue::TimestampSecond(Some(value), _), _) => value
            .checked_mul(1_000_000)
            .ok_or_else(|| timestamp_overflow_error(arg_index)),
        Expr::Literal(ScalarValue::TimestampMillisecond(Some(value), _), _) => value
            .checked_mul(1_000)
            .ok_or_else(|| timestamp_overflow_error(arg_index)),
        Expr::Literal(ScalarValue::TimestampMicrosecond(Some(value), _), _) => Ok(*value),
        Expr::Literal(ScalarValue::TimestampNanosecond(Some(value), _), _) => Ok(value / 1_000),
        Expr::Literal(ScalarValue::Utf8(Some(value)), _)
        | Expr::Literal(ScalarValue::Utf8View(Some(value)), _)
        | Expr::Literal(ScalarValue::LargeUtf8(Some(value)), _) => {
            parse_snapshot_timestamp_value(value).map_err(|err| {
                DataFusionError::Plan(format!(
                    "invalid ducklake_scan argument #{arg_index} snapshot timestamp: {err}"
                ))
            })
        }
        _ => literal_i64(expr, arg_index, "snapshot timestamp"),
    }
}

fn timestamp_overflow_error(arg_index: usize) -> DataFusionError {
    DataFusionError::Plan(format!(
        "ducklake_scan argument #{arg_index} snapshot timestamp overflows microseconds"
    ))
}

fn literal_i64(expr: &Expr, arg_index: usize, expected: &str) -> Result<i64> {
    let Expr::Literal(scalar, _) = expr else {
        return Err(DataFusionError::Plan(format!(
            "ducklake_scan argument #{arg_index} must be a literal"
        )));
    };

    match scalar {
        ScalarValue::Int8(Some(value)) => Ok(i64::from(*value)),
        ScalarValue::Int16(Some(value)) => Ok(i64::from(*value)),
        ScalarValue::Int32(Some(value)) => Ok(i64::from(*value)),
        ScalarValue::Int64(Some(value)) => Ok(*value),
        ScalarValue::UInt8(Some(value)) => Ok(i64::from(*value)),
        ScalarValue::UInt16(Some(value)) => Ok(i64::from(*value)),
        ScalarValue::UInt32(Some(value)) => Ok(i64::from(*value)),
        ScalarValue::UInt64(Some(value)) => i64::try_from(*value).map_err(|_| {
            DataFusionError::Plan(format!(
                "ducklake_scan argument #{arg_index} {expected} is too large for i64"
            ))
        }),
        ScalarValue::Utf8(Some(value))
        | ScalarValue::Utf8View(Some(value))
        | ScalarValue::LargeUtf8(Some(value)) => value.parse::<i64>().map_err(|err| {
            DataFusionError::Plan(format!(
                "invalid ducklake_scan argument #{arg_index} {expected}: {err}"
            ))
        }),
        _ => Err(DataFusionError::Plan(format!(
            "ducklake_scan argument #{arg_index} must be a non-null integer or integer string literal for {expected}, got {:?}",
            scalar.data_type()
        ))),
    }
}

fn create_table_provider_blocking(config: DuckLakeTableConfig) -> Result<Arc<dyn TableProvider>> {
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|err| DataFusionError::External(Box::new(err)))?;
        runtime.block_on(create_table_from_config(config))
    })
    .join()
    .map_err(|_| DataFusionError::Plan("ducklake_scan provider initialization panicked".into()))?
}

#[cfg(feature = "quack")]
fn parse_quack_ssl_option(options: &HashMap<String, String>) -> Result<Option<bool>> {
    match (options.get("ssl"), options.get("disable_ssl")) {
        (Some(_), Some(_)) => Err(DataFusionError::Plan(
            "DuckLake Quack options ssl and disable_ssl are mutually exclusive".into(),
        )),
        (Some(value), None) => parse_bool_option("ssl", value).map(Some),
        (None, Some(value)) => parse_bool_option("disable_ssl", value).map(|value| Some(!value)),
        (None, None) => Ok(None),
    }
}

fn parse_bool_option(name: &str, value: &str) -> Result<bool> {
    match value.to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(DataFusionError::Plan(format!(
            "invalid DuckLake boolean option {name}: {value:?}"
        ))),
    }
}

fn parse_virtual_columns_option(options: &HashMap<String, String>) -> Result<bool> {
    match (
        options.get("virtual_columns"),
        options.get("include_virtual_columns"),
    ) {
        (Some(_), Some(_)) => Err(DataFusionError::Plan(
            "DuckLake options virtual_columns and include_virtual_columns are mutually exclusive"
                .into(),
        )),
        (Some(value), None) => parse_bool_option("virtual_columns", value),
        (None, Some(value)) => parse_bool_option("include_virtual_columns", value),
        (None, None) => Ok(false),
    }
}

fn default_backend_kind() -> String {
    #[cfg(feature = "sqlite")]
    {
        return "sqlite".to_string();
    }
    #[cfg(all(not(feature = "sqlite"), feature = "duckdb"))]
    {
        return "duckdb".to_string();
    }
    #[cfg(all(not(feature = "sqlite"), not(feature = "duckdb"), feature = "postgres"))]
    {
        return "postgres".to_string();
    }
    #[cfg(all(
        not(feature = "sqlite"),
        not(feature = "duckdb"),
        not(feature = "postgres"),
        feature = "quack"
    ))]
    {
        return "quack".to_string();
    }
    #[allow(unreachable_code)]
    "none".to_string()
}

fn parse_snapshot_selector(options: &HashMap<String, String>) -> Result<Option<SnapshotSelector>> {
    match (
        options.get("snapshot_version"),
        options.get("snapshot_timestamp"),
    ) {
        (Some(_), Some(_)) => Err(DataFusionError::Plan(
            "snapshot_version and snapshot_timestamp are mutually exclusive".into(),
        )),
        (Some(version), None) => version
            .parse::<i64>()
            .map(|version| Some(SnapshotSelector::Version(SnapshotId(version))))
            .map_err(|err| {
                DataFusionError::Plan(format!("invalid DuckLake snapshot_version: {err}"))
            }),
        (None, Some(timestamp)) => parse_snapshot_timestamp_value(timestamp)
            .map(|timestamp| Some(SnapshotSelector::AsOf(timestamp)))
            .map_err(|err| {
                DataFusionError::Plan(format!("invalid DuckLake snapshot_timestamp: {err}"))
            }),
        (None, None) => Ok(None),
    }
}

fn parse_snapshot_timestamp_value(raw: &str) -> std::result::Result<i64, String> {
    let value = raw.trim();
    if let Ok(micros) = value.parse::<i64>() {
        return Ok(micros);
    }
    parse_timestamp_micros(value).ok_or_else(|| {
        "expected integer DuckLake microseconds or timestamp string YYYY-MM-DD HH:MM:SS[.ffffff][Z|+HH[:MM]]"
            .to_string()
    })
}

fn parse_timestamp_micros(raw: &str) -> Option<i64> {
    let value = raw.trim().replace('T', " ");
    if value.len() < 19 {
        return None;
    }

    let year = value.get(0..4)?.parse::<i64>().ok()?;
    let month = value.get(5..7)?.parse::<i64>().ok()?;
    let day = value.get(8..10)?.parse::<i64>().ok()?;
    let hour = value.get(11..13)?.parse::<i64>().ok()?;
    let minute = value.get(14..16)?.parse::<i64>().ok()?;
    let second = value.get(17..19)?.parse::<i64>().ok()?;

    let mut rest = value.get(19..).unwrap_or("").trim();
    let mut micros = 0;
    if let Some(fraction) = rest.strip_prefix('.') {
        let end = fraction
            .find(|ch: char| !ch.is_ascii_digit())
            .unwrap_or(fraction.len());
        let digits = &fraction[..end];
        let padded = format!("{digits:0<6}");
        micros = padded.get(..6)?.parse::<i64>().ok()?;
        rest = fraction[end..].trim();
    }

    let offset_seconds = parse_timezone_offset_seconds(rest).unwrap_or(0);
    let days = days_from_civil(year, month, day);
    let local_seconds = days
        .checked_mul(86_400)?
        .checked_add(hour.checked_mul(3_600)?)?
        .checked_add(minute.checked_mul(60)?)?
        .checked_add(second)?;
    local_seconds
        .checked_sub(offset_seconds)?
        .checked_mul(1_000_000)?
        .checked_add(micros)
}

fn parse_timezone_offset_seconds(raw: &str) -> Option<i64> {
    let value = raw.trim();
    if value.is_empty() || value.eq_ignore_ascii_case("z") {
        return Some(0);
    }

    let sign = match value.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let body = &value[1..];
    let hour = body.get(0..2)?.parse::<i64>().ok()?;
    let minute = if body.len() >= 5 && body.as_bytes().get(2) == Some(&b':') {
        body.get(3..5)?.parse::<i64>().ok()?
    } else if body.len() >= 4 {
        body.get(2..4)?.parse::<i64>().ok()?
    } else {
        0
    };
    Some(sign * (hour * 3_600 + minute * 60))
}

fn days_from_civil(year: i64, month: i64, day: i64) -> i64 {
    let year = year - i64::from(month <= 2);
    let era = if year >= 0 { year } else { year - 399 } / 400;
    let year_of_era = year - era * 400;
    let month_prime = month + if month > 2 { -3 } else { 9 };
    let day_of_year = (153 * month_prime + 2) / 5 + day - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

fn register_object_store_from_options(
    state: &dyn Session,
    options: &HashMap<String, String>,
) -> Result<()> {
    let Some(raw_url) = options.get("object_store_url") else {
        return Ok(());
    };

    let object_store_url = ObjectStoreUrl::parse(raw_url)?;

    let store: Arc<dyn ObjectStore> =
        if let Some(local_path) = options.get("object_store_local_path") {
            Arc::new(LocalFileSystem::new_with_prefix(local_path).map_err(object_store_err)?)
        } else {
            let config = object_store_config_options(options);
            let (store, object_path) = parse_url_opts(
                object_store_url.as_ref(),
                config
                    .iter()
                    .map(|(key, value)| (key.as_str(), value.as_str())),
            )
            .map_err(object_store_err)?;
            if !object_path.as_ref().is_empty() {
                return Err(DataFusionError::Plan(format!(
                    "DuckLake object_store_url must identify a store root, got path {}",
                    object_path
                )));
            }
            Arc::from(store)
        };

    state
        .runtime_env()
        .register_object_store(object_store_url.as_ref(), store);
    Ok(())
}

fn object_store_config_options(options: &HashMap<String, String>) -> Vec<(String, String)> {
    options
        .iter()
        .filter_map(|(key, value)| {
            key.strip_prefix("object_store_config.")
                .or_else(|| key.strip_prefix("object_store_config_"))
                .map(|stripped| (stripped.to_string(), value.clone()))
        })
        .collect()
}

fn object_store_err(err: datafusion::object_store::Error) -> DataFusionError {
    DataFusionError::External(Box::new(err))
}

#[cfg(test)]
#[path = "factory/tests.rs"]
mod tests;
