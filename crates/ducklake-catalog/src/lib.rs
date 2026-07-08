//! Pure DuckLake catalog model and resolution logic.
//!
//! This crate intentionally has no DataFusion, Arrow, object_store, async, or
//! driver dependencies. It contains the format-level pieces that can be shared
//! across every catalog transport: metadata models, schema reconstruction,
//! DuckLake type parsing, field-id remapping, validity-window handling, path
//! helpers, and file/table statistics.
//!
//! Use this crate directly when you need DuckLake metadata logic without
//! depending on a concrete storage backend or DataFusion version. Use
//! `ducklake-storage` for backend I/O and `datafusion-ducklake-provider` for
//! DataFusion table providers.

pub mod catalog;
pub mod schema;
pub mod stats;
pub mod types;

pub use catalog::*;
pub use schema::*;
pub use stats::*;
pub use types::*;

/// DuckLake catalog format version supported by this implementation.
pub const SUPPORTED_VERSION: &str = "1.0";

/// Errors produced by pure catalog resolution logic.
#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("unsupported DuckLake catalog version {found}; supported version is {supported}")]
    UnsupportedVersion { found: String, supported: String },

    #[error("{0} not found")]
    NotFound(String),

    #[error("invalid catalog metadata: {0}")]
    InvalidCatalog(String),

    #[error("invalid DuckLake type: {0}")]
    InvalidType(#[from] TypeParseError),

    #[error("backend error: {0}")]
    Backend(String),
}
