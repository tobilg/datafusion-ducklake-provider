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

/// A DuckLake catalog format version this implementation can read and write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DuckLakeVersion {
    V1_0,
    V1_1,
}

impl DuckLakeVersion {
    /// The newest supported format version. New catalogs use it by default.
    pub const LATEST: Self = Self::V1_1;

    /// Every supported format version, oldest first.
    pub const SUPPORTED: [Self; 2] = [Self::V1_0, Self::V1_1];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::V1_0 => "1.0",
            Self::V1_1 => "1.1",
        }
    }

    /// Parses a `ducklake_metadata` version value. Unsupported versions,
    /// including pre-1.0 and development versions, are rejected.
    pub fn parse(value: &str) -> Result<Self, CatalogError> {
        match value.trim() {
            "1.0" => Ok(Self::V1_0),
            "1.1" => Ok(Self::V1_1),
            other => Err(CatalogError::UnsupportedVersion {
                found: other.to_string(),
                supported: Self::supported_list(),
            }),
        }
    }

    /// Whether the catalog has the 1.1 metadata layout: the added metadata
    /// columns, `ducklake_view_column_tag`, and `_ducklake_`-prefixed system
    /// columns in inlined data tables.
    pub fn supports_v1_1_metadata(self) -> bool {
        self >= Self::V1_1
    }

    pub fn supported_list() -> String {
        Self::SUPPORTED.map(Self::as_str).join(", ")
    }
}

impl std::fmt::Display for DuckLakeVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Errors produced by pure catalog resolution logic.
#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("unsupported DuckLake catalog version {found}; supported versions are {supported}")]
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
