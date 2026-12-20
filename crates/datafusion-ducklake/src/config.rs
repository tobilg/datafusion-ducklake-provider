use std::any::Any;
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use std::sync::{Arc, Mutex};

use datafusion::common::config::{ConfigEntry, ConfigExtension, ExtensionOptions};
use datafusion::common::{DataFusionError, Result};
use datafusion::prelude::{SessionConfig, SessionContext};

#[cfg(feature = "sqlite")]
use crate::sql::DuckLakeSqliteTransaction;

pub use crate::sql::ducklake_sql;

pub const DUCKLAKE_CONFIG_PREFIX: &str = "ducklake";
pub const DUCKLAKE_DEFAULT_MAX_RETRY_COUNT: usize = 10;
pub const DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT: usize = 10;

#[derive(Debug, Clone)]
pub struct DuckLakeConfig {
    /// Session-scoped target file size for DuckLake append writes and compaction.
    ///
    /// This is the DataFusion-native equivalent of DuckDB's
    /// `ducklake_target_file_size` setting.
    pub target_file_size: Option<String>,
    /// Session-scoped maximum number of commit retries for conflicting DuckLake
    /// transactions.
    ///
    /// This is the DataFusion-native equivalent of DuckDB's
    /// `ducklake_max_retry_count` setting.
    pub max_retry_count: usize,
    /// Session-scoped default for DuckLake data inlining when no persisted
    /// `data_inlining_row_limit` metadata option exists.
    ///
    /// This is the DataFusion-native equivalent of DuckDB's
    /// `ducklake_default_data_inlining_row_limit` setting.
    pub default_data_inlining_row_limit: usize,
    /// Session-scoped DuckLake format version for catalogs created by
    /// `ATTACH` without a `DUCKLAKE_VERSION` option. `None` creates catalogs
    /// at the latest supported version. Existing catalogs keep their version.
    ///
    /// This is the DataFusion-native equivalent of DuckDB's
    /// `ducklake_default_version` setting.
    pub default_version: Option<String>,
    /// Session-scoped opt-in path-containment guard.
    ///
    /// When enabled, every catalog-supplied file path resolved for read, write,
    /// or maintenance I/O must resolve to a location within the catalog's
    /// `data_path` (same object-store scheme/authority, no `..`-escape, no
    /// absolute or scheme-changing paths). Resolved paths that escape are
    /// rejected with a planning error. Defaults to `false` (trust the catalog),
    /// matching the reference DuckLake implementation; enable it when reading
    /// untrusted or shared catalogs. The guard is session-wide, so it applies to
    /// every catalog attached in the session.
    pub contain_paths: bool,
    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]
    pub(crate) pending_commit_info: Arc<Mutex<Option<DuckLakePendingCommitInfo>>>,
    #[cfg(feature = "sqlite")]
    pub(crate) sqlite_transaction: Arc<Mutex<Option<DuckLakeSqliteTransaction>>>,
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DuckLakePendingCommitInfo {
    pub catalog_name: String,
    pub author: String,
    pub commit_message: String,
    pub commit_extra_info: Option<String>,
}

impl Default for DuckLakeConfig {
    fn default() -> Self {
        Self {
            target_file_size: None,
            max_retry_count: DUCKLAKE_DEFAULT_MAX_RETRY_COUNT,
            default_data_inlining_row_limit: DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT,
            default_version: None,
            contain_paths: false,
            #[cfg(any(
                feature = "sqlite",
                feature = "duckdb",
                feature = "postgres",
                feature = "quack"
            ))]
            pending_commit_info: Arc::new(Mutex::new(None)),
            #[cfg(feature = "sqlite")]
            sqlite_transaction: Arc::new(Mutex::new(None)),
        }
    }
}

impl DuckLakeConfig {
    pub fn target_file_size_bytes(&self) -> Result<Option<usize>> {
        self.target_file_size
            .as_deref()
            .map(|value| parse_size_bytes(value, "ducklake.target_file_size"))
            .transpose()
    }

    pub fn max_retry_count(&self) -> usize {
        self.max_retry_count
    }

    pub fn default_data_inlining_row_limit(&self) -> usize {
        self.default_data_inlining_row_limit
    }

    /// The format version for new catalogs, if one is configured.
    pub fn default_version(&self) -> Result<Option<ducklake_catalog::DuckLakeVersion>> {
        self.default_version
            .as_deref()
            .map(|value| parse_ducklake_version(value, "ducklake.default_version"))
            .transpose()
    }

    pub fn contain_paths(&self) -> bool {
        self.contain_paths
    }

    pub fn reset_target_file_size(&mut self) {
        self.target_file_size = None;
    }

    pub fn reset_max_retry_count(&mut self) {
        self.max_retry_count = DUCKLAKE_DEFAULT_MAX_RETRY_COUNT;
    }

    pub fn reset_default_data_inlining_row_limit(&mut self) {
        self.default_data_inlining_row_limit = DUCKLAKE_DEFAULT_DATA_INLINING_ROW_LIMIT;
    }

    pub fn reset_contain_paths(&mut self) {
        self.contain_paths = false;
    }

    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]
    pub(crate) fn set_pending_commit_info(&self, info: DuckLakePendingCommitInfo) -> Result<()> {
        let mut guard = self.pending_commit_info.lock().map_err(|_| {
            DataFusionError::Execution("DuckLake commit metadata lock is poisoned".into())
        })?;
        *guard = Some(info);
        Ok(())
    }
}

impl ExtensionOptions for DuckLakeConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn cloned(&self) -> Box<dyn ExtensionOptions> {
        Box::new(self.clone())
    }

    fn set(&mut self, key: &str, value: &str) -> Result<()> {
        match key {
            "target_file_size" => {
                parse_size_bytes(value, "ducklake.target_file_size")?;
                self.target_file_size = Some(value.to_string());
                Ok(())
            }
            "max_retry_count" => {
                self.max_retry_count = parse_max_retry_count(value, "ducklake.max_retry_count")?;
                Ok(())
            }
            "default_data_inlining_row_limit" => {
                self.default_data_inlining_row_limit = parse_nonnegative_usize_option(
                    value,
                    "ducklake.default_data_inlining_row_limit",
                )?;
                Ok(())
            }
            "default_version" => {
                // An empty value restores the default: the latest version.
                self.default_version = if value.is_empty() {
                    None
                } else {
                    Some(
                        parse_ducklake_version(value, "ducklake.default_version")?
                            .as_str()
                            .to_string(),
                    )
                };
                Ok(())
            }
            "contain_paths" => {
                self.contain_paths = parse_bool_option(value, "ducklake.contain_paths")?;
                Ok(())
            }
            other => Err(DataFusionError::Configuration(format!(
                "Config value {other:?} not found on DuckLakeConfig"
            ))),
        }
    }

    fn entries(&self) -> Vec<ConfigEntry> {
        vec![
            ConfigEntry {
                key: "target_file_size".to_string(),
                value: self.target_file_size.clone(),
                description: "Session-scoped DuckLake append and compaction target file size",
            },
            ConfigEntry {
                key: "max_retry_count".to_string(),
                value: Some(self.max_retry_count.to_string()),
                description: "Session-scoped maximum number of DuckLake commit retries",
            },
            ConfigEntry {
                key: "default_data_inlining_row_limit".to_string(),
                value: Some(self.default_data_inlining_row_limit.to_string()),
                description: "Session-scoped DuckLake data inlining row limit fallback",
            },
            ConfigEntry {
                key: "default_version".to_string(),
                value: self.default_version.clone(),
                description: "Session-scoped DuckLake format version for newly created catalogs",
            },
            ConfigEntry {
                key: "contain_paths".to_string(),
                value: Some(self.contain_paths.to_string()),
                description: "Session-scoped opt-in guard rejecting catalog file paths outside data_path",
            },
        ]
    }
}

/// Parses a DuckLake format version given as a setting or ATTACH option.
pub(crate) fn parse_ducklake_version(
    value: &str,
    option: &str,
) -> Result<ducklake_catalog::DuckLakeVersion> {
    ducklake_catalog::DuckLakeVersion::parse(value.trim()).map_err(|_| {
        DataFusionError::Configuration(format!(
            "unsupported DuckLake version {value:?} for {option}; supported versions are {}",
            ducklake_catalog::DuckLakeVersion::supported_list()
        ))
    })
}

impl ConfigExtension for DuckLakeConfig {
    const PREFIX: &'static str = DUCKLAKE_CONFIG_PREFIX;
}

pub fn register_ducklake_config_options(ctx: &SessionContext) {
    ensure_ducklake_config_options(ctx);
}

pub(crate) fn ensure_ducklake_config_options(ctx: &SessionContext) {
    let registered = ctx
        .state_ref()
        .read()
        .config()
        .options()
        .extensions
        .get::<DuckLakeConfig>()
        .is_some();
    if !registered {
        ctx.state_ref()
            .write()
            .config_mut()
            .options_mut()
            .extensions
            .insert(DuckLakeConfig::default());
    }
}

/// The session's format version for newly created catalogs, if configured.
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
pub(crate) fn ducklake_session_default_version(
    ctx: &SessionContext,
) -> Result<Option<ducklake_catalog::DuckLakeVersion>> {
    ctx.state_ref()
        .read()
        .config()
        .options()
        .extensions
        .get::<DuckLakeConfig>()
        .map(DuckLakeConfig::default_version)
        .transpose()
        .map(Option::flatten)
}

pub fn reset_ducklake_target_file_size(ctx: &SessionContext) -> Result<()> {
    let state_ref = ctx.state_ref();
    let mut state = state_ref.write();
    let Some(config) = state
        .config_mut()
        .options_mut()
        .extensions
        .get_mut::<DuckLakeConfig>()
    else {
        return Err(DataFusionError::Configuration(
            "DuckLake config options are not registered".into(),
        ));
    };
    config.reset_target_file_size();
    Ok(())
}

pub fn reset_ducklake_max_retry_count(ctx: &SessionContext) -> Result<()> {
    let state_ref = ctx.state_ref();
    let mut state = state_ref.write();
    let Some(config) = state
        .config_mut()
        .options_mut()
        .extensions
        .get_mut::<DuckLakeConfig>()
    else {
        return Err(DataFusionError::Configuration(
            "DuckLake config options are not registered".into(),
        ));
    };
    config.reset_max_retry_count();
    Ok(())
}

pub fn reset_ducklake_default_data_inlining_row_limit(ctx: &SessionContext) -> Result<()> {
    let state_ref = ctx.state_ref();
    let mut state = state_ref.write();
    let Some(config) = state
        .config_mut()
        .options_mut()
        .extensions
        .get_mut::<DuckLakeConfig>()
    else {
        return Err(DataFusionError::Configuration(
            "DuckLake config options are not registered".into(),
        ));
    };
    config.reset_default_data_inlining_row_limit();
    Ok(())
}

pub fn session_config_with_ducklake_options(mut config: SessionConfig) -> SessionConfig {
    if config
        .options()
        .extensions
        .get::<DuckLakeConfig>()
        .is_none()
    {
        config
            .options_mut()
            .extensions
            .insert(DuckLakeConfig::default());
    }
    config
}

fn parse_max_retry_count(value: &str, option_name: &str) -> Result<usize> {
    parse_nonnegative_usize_option(value, option_name)
}

fn parse_nonnegative_usize_option(value: &str, option_name: &str) -> Result<usize> {
    let value = value.trim();
    if value.is_empty() {
        return Err(DataFusionError::Configuration(format!(
            "DuckLake config option {option_name} cannot be empty"
        )));
    }
    value.parse::<usize>().map_err(|err| {
        DataFusionError::Configuration(format!(
            "DuckLake config option {option_name} has invalid non-negative integer {value:?}: {err}"
        ))
    })
}

fn parse_bool_option(value: &str, option_name: &str) -> Result<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        other => Err(DataFusionError::Configuration(format!(
            "DuckLake config option {option_name} has invalid boolean {other:?}"
        ))),
    }
}

pub(crate) fn parse_size_bytes(value: &str, option_name: &str) -> Result<usize> {
    let value = value.trim();
    if value.is_empty() {
        return Err(DataFusionError::Plan(format!(
            "DuckLake metadata option {option_name} cannot be empty"
        )));
    }

    let mut split = value.len();
    let mut seen_dot = false;
    for (index, ch) in value.char_indices() {
        if ch.is_ascii_digit() {
            continue;
        }
        if ch == '.' && !seen_dot {
            seen_dot = true;
            continue;
        }
        split = index;
        break;
    }
    if split == 0 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake metadata option {option_name} has invalid size {value:?}"
        )));
    }
    let number = value[..split].parse::<f64>().map_err(|err| {
        DataFusionError::Plan(format!(
            "DuckLake metadata option {option_name} has invalid size {value:?}: {err}"
        ))
    })?;
    if !number.is_finite() || number <= 0.0 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake metadata option {option_name} must be greater than zero"
        )));
    }

    let suffix = value[split..].trim().to_ascii_lowercase().replace(' ', "");
    let multiplier = match suffix.as_str() {
        "" | "b" | "byte" | "bytes" => 1_f64,
        "k" | "kb" | "kib" => 1024_f64,
        "m" | "mb" | "mib" => 1024_f64 * 1024_f64,
        "g" | "gb" | "gib" => 1024_f64 * 1024_f64 * 1024_f64,
        other => {
            return Err(DataFusionError::Plan(format!(
                "DuckLake metadata option {option_name} has unsupported size unit {other:?}"
            )));
        }
    };
    let bytes = number * multiplier;
    if !bytes.is_finite() || bytes > usize::MAX as f64 {
        return Err(DataFusionError::Plan(format!(
            "DuckLake metadata option {option_name} size {value:?} overflows usize"
        )));
    }
    Ok(bytes as usize)
}
