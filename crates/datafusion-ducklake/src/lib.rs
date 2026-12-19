//! Apache DataFusion integration for DuckLake tables.
//!
//! This crate is the DataFusion-facing layer of the workspace. It provides:
//!
//! - [`DuckLakeTable`] for direct `TableProvider` registration.
//! - [`DuckLakeCatalog`] for registering a whole DuckLake catalog as a
//!   DataFusion catalog provider.
//! - `DuckLakeTableFactory` and `DuckLakeTableFunction` for external-table
//!   style registration when a backend feature is enabled.
//! - [`DuckLakeSessionContext`] and [`ducklake_sql`] for DuckDB-shaped DuckLake
//!   convenience SQL such as `ATTACH`, `DETACH`, metadata functions, settings,
//!   maintenance helpers, and supported DDL/DML compatibility shims.
//!
//! The crate re-exports its pinned DataFusion dependency as [`datafusion`].
//! Applications that need the lower-level backend handles can use
//! `ducklake-storage`; applications that only need pure DuckLake metadata logic
//! can use `ducklake-catalog`.
//!
//! # Quickstart
//!
//! ```no_run
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! use datafusion_ducklake_provider::DuckLakeSessionContext;
//!
//! let ctx = DuckLakeSessionContext::new();
//! ctx.sql(
//!     "ATTACH 'ducklake:sqlite:metadata.sqlite' AS lake (DATA_PATH 'data/')",
//! )
//! .await?;
//!
//! ctx.sql("SELECT * FROM lake.main.numbers LIMIT 10")
//!     .await?
//!     .show()
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! See the repository `docs/quickstart.md`, `docs/user-guide.md`, and
//! `docs/sql-reference.md` files for end-to-end examples and the supported SQL
//! surface.

pub mod catalog;
pub mod config;
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
pub mod factory;
mod materialize_exec;
pub mod object_store;
pub mod planner;
pub mod provider;
pub mod session;
pub mod sql;
mod variant;
#[cfg(feature = "variant")]
mod variant_sql;

pub use catalog::{
    DuckLakeCatalog, DuckLakeSchema, register_ducklake_catalog,
    register_ducklake_catalog_at_snapshot,
    register_ducklake_catalog_at_snapshot_with_virtual_columns,
    register_ducklake_catalog_with_virtual_columns,
};
pub use config::{
    DuckLakeConfig, register_ducklake_config_options,
    reset_ducklake_default_data_inlining_row_limit, reset_ducklake_max_retry_count,
    reset_ducklake_target_file_size, session_config_with_ducklake_options,
};
pub use datafusion;
#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
pub use factory::{DuckLakeTableFactory, DuckLakeTableFunction, register_ducklake_table_function};
pub use object_store::{DuckLakeObjectStoreConfig, register_ducklake_object_store};
pub use planner::{DuckLakeVirtualColumnAnalyzer, register_ducklake_virtual_column_analyzer};
pub use provider::{
    DuckLakePartitionSpec, DuckLakeTable, FlushInlinedDataResult, MaintenanceOperationResult,
    MergeAdjacentOptions, MergeAdjacentResult, OrphanFile, RewriteDataFilesOptions,
    RewriteDataFilesResult, alter_column_nullability, alter_partitioning, cleanup_old_files,
    cleanup_orphan_files, expire_snapshots, flush_inlined_data, flush_inlined_data_for_catalog,
    merge_adjacent_files, merge_adjacent_files_for_catalog, merge_adjacent_files_with_options,
    rewrite_data_files, rewrite_data_files_for_catalog, rewrite_data_files_with_options,
};
pub use session::DuckLakeSessionContext;
#[cfg(feature = "variant")]
pub use session::register_ducklake_variant_support;
pub use sql::ducklake_sql;
