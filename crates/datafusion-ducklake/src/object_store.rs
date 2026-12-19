use std::fmt;
use std::sync::Arc;

use datafusion::catalog::Session;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::object_store::ObjectStoreUrl;
use datafusion::object_store::{ObjectStore, local::LocalFileSystem, parse_url_opts};
use datafusion::prelude::SessionContext;
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
use std::collections::HashMap;

/// Object-store registration settings for DuckLake data and delete files.
///
/// DuckLake catalog metadata stores data paths such as `s3://bucket/prefix`.
/// DataFusion must have a matching object-store root registered before those
/// paths can be read, written, or cleaned up.
#[derive(Clone, Eq, PartialEq)]
pub struct DuckLakeObjectStoreConfig {
    /// Store root to register, such as `s3://bucket`.
    pub object_store_url: String,
    /// Optional local filesystem path to mount at `object_store_url`.
    pub object_store_local_path: Option<String>,
    /// Configuration pairs passed to `object_store::parse_url_opts`.
    pub object_store_config: Vec<(String, String)>,
}

impl DuckLakeObjectStoreConfig {
    pub fn new(object_store_url: impl Into<String>) -> Self {
        Self {
            object_store_url: object_store_url.into(),
            object_store_local_path: None,
            object_store_config: Vec::new(),
        }
    }

    pub fn with_local_path(mut self, path: impl Into<String>) -> Self {
        self.object_store_local_path = Some(path.into());
        self
    }

    pub fn with_config(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.object_store_config.push((key.into(), value.into()));
        self
    }
}

impl fmt::Debug for DuckLakeObjectStoreConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DuckLakeObjectStoreConfig")
            .field("object_store_url", &self.object_store_url)
            .field("object_store_local_path", &self.object_store_local_path)
            .field(
                "object_store_config",
                &RedactedOptions(&self.object_store_config),
            )
            .finish()
    }
}

struct RedactedOptions<'a>(&'a [(String, String)]);

impl fmt::Debug for RedactedOptions<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let options = self
            .0
            .iter()
            .map(|(key, value)| {
                if is_sensitive_object_store_key(key) {
                    (key.as_str(), "<redacted>")
                } else {
                    (key.as_str(), value.as_str())
                }
            })
            .collect::<Vec<_>>();
        f.debug_list().entries(options).finish()
    }
}

fn is_sensitive_object_store_key(key: &str) -> bool {
    let normalized = key.to_ascii_lowercase();
    normalized.contains("secret")
        || normalized.contains("token")
        || normalized.contains("credential")
        || normalized == "aws_access_key_id"
}

/// Registers a DuckLake object store on a DataFusion context.
pub fn register_ducklake_object_store(
    ctx: &SessionContext,
    config: &DuckLakeObjectStoreConfig,
) -> Result<()> {
    let state = ctx.state();
    register_ducklake_object_store_with_session(&state, config)
}

pub(crate) fn register_ducklake_object_store_with_session(
    state: &dyn Session,
    config: &DuckLakeObjectStoreConfig,
) -> Result<()> {
    let object_store_url = ObjectStoreUrl::parse(&config.object_store_url)?;

    let store: Arc<dyn ObjectStore> = if let Some(local_path) = &config.object_store_local_path {
        Arc::new(LocalFileSystem::new_with_prefix(local_path).map_err(object_store_err)?)
    } else {
        let (store, object_path) = parse_url_opts(
            object_store_url.as_ref(),
            config
                .object_store_config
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

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
pub(crate) fn ducklake_object_store_config_from_options(
    options: &HashMap<String, String>,
) -> Option<DuckLakeObjectStoreConfig> {
    let raw_url = options.get("object_store_url")?;
    let mut config = DuckLakeObjectStoreConfig::new(raw_url.clone());
    config.object_store_local_path = options.get("object_store_local_path").cloned();
    config.object_store_config = object_store_config_options(options);
    Some(config)
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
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
mod tests {
    use super::DuckLakeObjectStoreConfig;

    #[cfg(any(
        feature = "sqlite",
        feature = "duckdb",
        feature = "postgres",
        feature = "quack"
    ))]
    #[test]
    fn object_store_config_options_accept_dot_and_underscore_prefixes() {
        use std::collections::HashMap;

        use super::ducklake_object_store_config_from_options;

        let options = HashMap::from([
            (
                "object_store_config.aws_endpoint".to_string(),
                "http://localhost:9000".to_string(),
            ),
            (
                "object_store_config_aws_region".to_string(),
                "us-east-1".to_string(),
            ),
            ("object_store_url".to_string(), "s3://mybucket".to_string()),
        ]);

        let mut config = ducklake_object_store_config_from_options(&options)
            .unwrap()
            .object_store_config;
        config.sort();
        assert_eq!(
            config,
            vec![
                (
                    "aws_endpoint".to_string(),
                    "http://localhost:9000".to_string()
                ),
                ("aws_region".to_string(), "us-east-1".to_string()),
            ]
        );
    }

    #[test]
    fn debug_redacts_object_store_credentials() {
        let config = DuckLakeObjectStoreConfig::new("s3://bucket")
            .with_config("aws_access_key_id", "AKIA_TEST")
            .with_config("aws_secret_access_key", "VERY_SECRET")
            .with_config("aws_region", "us-east-1");

        let rendered = format!("{config:?}");
        assert!(!rendered.contains("AKIA_TEST"));
        assert!(!rendered.contains("VERY_SECRET"));
        assert!(rendered.contains("us-east-1"));
        assert!(rendered.contains("<redacted>"));
    }

    /// `object-store-s3` reaches the `object_store` crate DataFusion uses only
    /// through a feature of `ducklake-storage`; without it, S3 URLs are
    /// rejected when the store is built.
    #[cfg(feature = "object-store-s3")]
    #[test]
    fn registers_an_s3_store() {
        use super::{ObjectStoreUrl, SessionContext, register_ducklake_object_store};

        let ctx = SessionContext::new();
        let config = DuckLakeObjectStoreConfig::new("s3://bucket")
            .with_config("aws_region", "us-east-1")
            .with_config("aws_endpoint", "http://localhost:9000");
        register_ducklake_object_store(&ctx, &config).unwrap();
        let url = ObjectStoreUrl::parse("s3://bucket").unwrap();
        assert!(ctx.runtime_env().object_store(url).is_ok());
    }
}
