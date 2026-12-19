use std::ops::Deref;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::dataframe::DataFrame;
use datafusion::execution::SessionState;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::prelude::{SessionConfig, SessionContext};

use crate::config::{ensure_ducklake_config_options, session_config_with_ducklake_options};
use crate::sql::ducklake_sql;

/// A DataFusion session context with DuckLake SQL compatibility shims.
///
/// This wrapper preserves the regular DataFusion [`SessionContext`] API through
/// [`Deref`] while routing [`Self::sql`] through [`ducklake_sql`]. Use
/// [`Self::inner`] or [`Self::into_inner`] when an API needs the raw
/// `SessionContext`.
#[derive(Clone)]
pub struct DuckLakeSessionContext {
    inner: SessionContext,
}

impl DuckLakeSessionContext {
    /// Creates a new DuckLake-aware context with the default DataFusion config.
    pub fn new() -> Self {
        Self::new_with_config(SessionConfig::new())
    }

    /// Creates a new DuckLake-aware context with the provided DataFusion config.
    pub fn new_with_config(config: SessionConfig) -> Self {
        Self::from_context(SessionContext::new_with_config(
            session_config_with_ducklake_options(config),
        ))
    }

    /// Creates a new DuckLake-aware context with the provided config and runtime.
    pub fn new_with_config_rt(config: SessionConfig, runtime: Arc<RuntimeEnv>) -> Self {
        Self::from_context(SessionContext::new_with_config_rt(
            session_config_with_ducklake_options(config),
            runtime,
        ))
    }

    /// Creates a new DuckLake-aware context from an existing session state.
    pub fn new_with_state(state: SessionState) -> Self {
        Self::from_context(SessionContext::new_with_state(state))
    }

    /// Wraps an existing DataFusion context and registers DuckLake config if
    /// missing. With the `variant` feature, it also registers the VARIANT
    /// type and functions of `datafusion-variant`.
    pub fn from_context(ctx: SessionContext) -> Self {
        #[cfg_attr(not(feature = "variant"), allow(unused_mut))]
        let mut ctx = ctx;
        ensure_ducklake_config_options(&ctx);
        #[cfg(feature = "variant")]
        register_ducklake_variant_support(&mut ctx)
            .expect("registering the datafusion-variant functions cannot fail");
        Self { inner: ctx }
    }

    /// Returns the wrapped DataFusion context.
    pub fn inner(&self) -> &SessionContext {
        &self.inner
    }

    /// Consumes the wrapper and returns the wrapped DataFusion context.
    pub fn into_inner(self) -> SessionContext {
        self.inner
    }

    /// Executes SQL with DuckLake compatibility shims before falling back to DataFusion.
    pub async fn sql(&self, sql: &str) -> Result<DataFrame> {
        ducklake_sql(&self.inner, sql).await
    }
}

/// Registers the VARIANT SQL type and the functions of `datafusion-variant`
/// (`parse_json`, `to_json`, `variant_get`, the `:` path operator, ...) in a
/// session, so it can query and write DuckLake variant columns. Sessions made
/// by [`DuckLakeSessionContext`] have them already. Registering twice does
/// nothing.
#[cfg(feature = "variant")]
pub fn register_ducklake_variant_support(ctx: &mut SessionContext) -> Result<()> {
    if datafusion::execution::FunctionRegistry::udf(ctx, "parse_json").is_ok() {
        return Ok(());
    }
    datafusion_variant::register_all(ctx)
}

impl Default for DuckLakeSessionContext {
    fn default() -> Self {
        Self::new()
    }
}

impl AsRef<SessionContext> for DuckLakeSessionContext {
    fn as_ref(&self) -> &SessionContext {
        self.inner()
    }
}

impl Deref for DuckLakeSessionContext {
    type Target = SessionContext;

    fn deref(&self) -> &Self::Target {
        self.inner()
    }
}

impl From<SessionContext> for DuckLakeSessionContext {
    fn from(ctx: SessionContext) -> Self {
        Self::from_context(ctx)
    }
}

impl From<DuckLakeSessionContext> for SessionContext {
    fn from(ctx: DuckLakeSessionContext) -> Self {
        ctx.into_inner()
    }
}
