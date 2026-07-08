#[cfg(feature = "sqlite")]
#[derive(Clone)]
pub(crate) struct DuckLakeSqliteTransaction {
    catalog_name: String,
    real_catalog_path: PathBuf,
    shadow_catalog_path: PathBuf,
    scratch_dir: PathBuf,
    data_root: PathBuf,
    initial_snapshot: SnapshotId,
    aborted: bool,
    initial_files: HashSet<PathBuf>,
    statements: Vec<String>,
    ctx: SessionContext,
    virtual_ctx: SessionContext,
}

#[cfg(feature = "sqlite")]
static SQLITE_TRANSACTION_FLUSH_CLAIMS: OnceLock<Mutex<HashMap<PathBuf, PathBuf>>> =
    OnceLock::new();

#[cfg(feature = "sqlite")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DuckLakeSqliteFlushClaim {
    NewlyClaimed,
    AlreadyOwned,
}

#[cfg(feature = "sqlite")]
enum DuckLakeSqliteTransactionShimError {
    Conflict(DataFusionError),
    Execution(DataFusionError),
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
#[derive(Debug, Clone)]
struct DuckLakeFlushInlinedDataSql {
    catalog_name: String,
    schema_name: Option<String>,
    table_name: Option<String>,
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
#[derive(Debug, Clone)]
enum DuckLakeMaintenanceSql {
    MergeAdjacent {
        catalog_name: String,
        schema_name: Option<String>,
        table_name: Option<String>,
        options: MergeAdjacentOptions,
    },
    RewriteDataFiles {
        catalog_name: String,
        schema_name: Option<String>,
        table_name: Option<String>,
        options: RewriteDataFilesOptions,
    },
    CleanupOldFiles {
        catalog_name: String,
        options: CleanupOldFilesOptions,
    },
    DeleteOrphanedFiles {
        catalog_name: String,
        options: CleanupOldFilesOptions,
    },
    ExpireSnapshots {
        catalog_name: String,
        options: ExpireSnapshotsOptions,
    },
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
#[derive(Debug, Clone)]
enum DuckLakeUserFunctionSql {
    TableInsertions {
        catalog_name: String,
        schema_name: String,
        table_name: String,
        start: SnapshotSelector,
        end: SnapshotSelector,
    },
    TableDeletions {
        catalog_name: String,
        schema_name: String,
        table_name: String,
        start: SnapshotSelector,
        end: SnapshotSelector,
    },
    TableChanges {
        catalog_name: String,
        schema_name: String,
        table_name: String,
        start: SnapshotSelector,
        end: SnapshotSelector,
    },
    AddDataFiles {
        catalog_name: String,
        schema_name: String,
        table_name: String,
        file_paths: Vec<String>,
        allow_missing: bool,
        ignore_extra_columns: bool,
        hive_partitioning: bool,
    },
    Snapshots {
        catalog_name: String,
    },
    TableInfo {
        catalog_name: String,
    },
    ListFiles {
        catalog_name: String,
        schema_name: String,
        table_name: String,
        selector: SnapshotSelector,
    },
    Options {
        catalog_name: String,
    },
    Settings {
        catalog_name: String,
    },
    CurrentSnapshot {
        catalog_name: String,
    },
    LastCommittedSnapshot {
        catalog_name: String,
    },
    SetOption {
        catalog_name: String,
        key: String,
        value: String,
        schema_name: Option<String>,
        table_name: Option<String>,
    },
    SetCommitMessage {
        catalog_name: String,
        author: String,
        commit_message: String,
        commit_extra_info: Option<String>,
    },
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
impl DuckLakeUserFunctionSql {
    fn catalog_name(&self) -> &str {
        match self {
            Self::Snapshots { catalog_name }
            | Self::TableInsertions { catalog_name, .. }
            | Self::TableDeletions { catalog_name, .. }
            | Self::TableChanges { catalog_name, .. }
            | Self::AddDataFiles { catalog_name, .. }
            | Self::TableInfo { catalog_name }
            | Self::ListFiles { catalog_name, .. }
            | Self::Options { catalog_name }
            | Self::Settings { catalog_name }
            | Self::CurrentSnapshot { catalog_name }
            | Self::LastCommittedSnapshot { catalog_name }
            | Self::SetOption { catalog_name, .. }
            | Self::SetCommitMessage { catalog_name, .. } => catalog_name,
        }
    }

    fn function_name(&self) -> &'static str {
        match self {
            Self::TableInsertions { .. } => "ducklake_table_insertions",
            Self::TableDeletions { .. } => "ducklake_table_deletions",
            Self::TableChanges { .. } => "ducklake_table_changes",
            Self::AddDataFiles { .. } => "ducklake_add_data_files",
            Self::Snapshots { .. } => "ducklake_snapshots",
            Self::TableInfo { .. } => "ducklake_table_info",
            Self::ListFiles { .. } => "ducklake_list_files",
            Self::Options { .. } => "ducklake_options",
            Self::Settings { .. } => "ducklake_settings",
            Self::CurrentSnapshot { .. } => "ducklake_current_snapshot",
            Self::LastCommittedSnapshot { .. } => "ducklake_last_committed_snapshot",
            Self::SetOption { .. } => "ducklake_set_option",
            Self::SetCommitMessage { .. } => "ducklake_set_commit_message",
        }
    }

    fn is_mutating(&self) -> bool {
        matches!(
            self,
            Self::AddDataFiles { .. } | Self::SetOption { .. } | Self::SetCommitMessage { .. }
        )
    }
}

#[cfg(any(
    feature = "sqlite",
    feature = "duckdb",
    feature = "postgres",
    feature = "quack"
))]
impl DuckLakeMaintenanceSql {
    fn catalog_name(&self) -> &str {
        match self {
            Self::MergeAdjacent { catalog_name, .. }
            | Self::RewriteDataFiles { catalog_name, .. }
            | Self::CleanupOldFiles { catalog_name, .. }
            | Self::DeleteOrphanedFiles { catalog_name, .. }
            | Self::ExpireSnapshots { catalog_name, .. } => catalog_name,
        }
    }

    fn function_name(&self) -> &'static str {
        match self {
            Self::MergeAdjacent { .. } => "ducklake_merge_adjacent_files",
            Self::RewriteDataFiles { .. } => "ducklake_rewrite_data_files",
            Self::CleanupOldFiles { .. } => "ducklake_cleanup_old_files",
            Self::DeleteOrphanedFiles { .. } => "ducklake_delete_orphaned_files",
            Self::ExpireSnapshots { .. } => "ducklake_expire_snapshots",
        }
    }
}

#[cfg(feature = "sqlite")]
impl std::fmt::Debug for DuckLakeSqliteTransaction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DuckLakeSqliteTransaction")
            .field("catalog_name", &self.catalog_name)
            .field("real_catalog_path", &self.real_catalog_path)
            .field("shadow_catalog_path", &self.shadow_catalog_path)
            .field("scratch_dir", &self.scratch_dir)
            .field("data_root", &self.data_root)
            .field("initial_snapshot", &self.initial_snapshot)
            .field("aborted", &self.aborted)
            .field("initial_files", &self.initial_files.len())
            .field("statements", &self.statements.len())
            .finish_non_exhaustive()
    }
}
