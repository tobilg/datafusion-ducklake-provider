//! DuckLake format version selection and 1.0 to 1.1 migration through ATTACH.

use std::path::Path;

use datafusion_ducklake_provider::datafusion::arrow::util::display::array_value_to_string;
use datafusion_ducklake_provider::datafusion::prelude::SessionContext;
use datafusion_ducklake_provider::ducklake_sql;
use ducklake_storage::CatalogBackend;
use tempfile::TempDir;

/// A catalog backend the version tests run against.
#[derive(Clone, Copy)]
enum Backend {
    Sqlite,
    #[cfg(feature = "duckdb")]
    DuckDb,
}

impl Backend {
    fn scheme(self) -> &'static str {
        match self {
            Self::Sqlite => "sqlite",
            #[cfg(feature = "duckdb")]
            Self::DuckDb => "duckdb",
        }
    }

    async fn version(self, catalog: &Path) -> String {
        match self {
            Self::Sqlite => {
                ducklake_storage::sqlite::SqliteCatalog::new(catalog)
                    .metadata()
                    .await
                    .unwrap()
                    .version
            }
            #[cfg(feature = "duckdb")]
            Self::DuckDb => {
                ducklake_storage::duckdb_file::DuckDbCatalog::new(catalog)
                    .metadata()
                    .await
                    .unwrap()
                    .version
            }
        }
    }
}

struct Lake {
    backend: Backend,
    dir: TempDir,
}

impl Lake {
    fn new(backend: Backend) -> Self {
        Self {
            backend,
            dir: TempDir::new().unwrap(),
        }
    }

    fn catalog(&self) -> std::path::PathBuf {
        self.dir.path().join("catalog.ducklake")
    }

    fn attach_sql(&self, options: &str) -> String {
        let data = self.dir.path().join("data");
        let options = if options.is_empty() {
            String::new()
        } else {
            format!(", {options}")
        };
        format!(
            "ATTACH 'ducklake:{}:{}' AS lake \
             (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10{options})",
            self.backend.scheme(),
            self.catalog().display(),
            data.display()
        )
    }

    async fn attach(&self, ctx: &SessionContext, options: &str) {
        run(ctx, &self.attach_sql(options)).await;
    }

    async fn attach_error(&self, options: &str) -> String {
        match ducklake_sql(&SessionContext::new(), &self.attach_sql(options)).await {
            Ok(_) => panic!("ATTACH with options {options:?} should fail"),
            Err(err) => err.to_string(),
        }
    }

    async fn version(&self) -> String {
        self.backend.version(&self.catalog()).await
    }
}

async fn run(ctx: &SessionContext, sql: &str) -> Vec<String> {
    let batches = ducklake_sql(ctx, sql)
        .await
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
        .collect()
        .await
        .unwrap_or_else(|err| panic!("{sql}: {err}"));
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|column| array_value_to_string(column, row).unwrap())
                    .collect::<Vec<_>>()
                    .join("|"),
            );
        }
    }
    rows
}

async fn error(ctx: &SessionContext, sql: &str) -> String {
    match ducklake_sql(ctx, sql).await {
        Ok(frame) => match frame.collect().await {
            Ok(_) => panic!("{sql} should fail"),
            Err(err) => err.to_string(),
        },
        Err(err) => err.to_string(),
    }
}

/// A session whose new catalogs are created at DuckLake 1.0.
async fn v1_0_session() -> SessionContext {
    let ctx = SessionContext::new();
    run(&ctx, "SET ducklake_default_version = '1.0'").await;
    ctx
}

async fn new_catalogs_use_the_requested_version(backend: Backend) {
    let latest = Lake::new(backend);
    latest.attach(&SessionContext::new(), "").await;
    assert_eq!(latest.version().await, "1.1");

    let pinned = Lake::new(backend);
    pinned
        .attach(&SessionContext::new(), "DUCKLAKE_VERSION '1.0'")
        .await;
    assert_eq!(pinned.version().await, "1.0");

    let session_default = Lake::new(backend);
    session_default.attach(&v1_0_session().await, "").await;
    assert_eq!(session_default.version().await, "1.0");

    // The ATTACH option wins over the session default.
    let option_wins = Lake::new(backend);
    option_wins
        .attach(&v1_0_session().await, "DUCKLAKE_VERSION '1.1'")
        .await;
    assert_eq!(option_wins.version().await, "1.1");

    // RESET restores the latest version.
    let reset = Lake::new(backend);
    let ctx = v1_0_session().await;
    run(&ctx, "RESET ducklake_default_version").await;
    reset.attach(&ctx, "").await;
    assert_eq!(reset.version().await, "1.1");

    let unsupported = Lake::new(backend)
        .attach_error("DUCKLAKE_VERSION '0.3'")
        .await;
    assert!(
        unsupported.contains("supported versions are 1.0, 1.1"),
        "{unsupported}"
    );
    let ctx = SessionContext::new();
    let unsupported = error(&ctx, "SET ducklake_default_version = '2.0'").await;
    assert!(
        unsupported.contains("supported versions are 1.0, 1.1"),
        "{unsupported}"
    );
}

async fn v1_0_catalog_migrates_only_on_request(backend: Backend) {
    let lake = Lake::new(backend);
    let ctx = v1_0_session().await;
    lake.attach(&ctx, "").await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT, name VARCHAR)").await;
    // Not reserved before 1.1.
    run(&ctx, "CREATE TABLE lake.main.legacy (_ducklake_note INT)").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (1, 'a'), (2, 'b')").await;
    run(&ctx, "DELETE FROM lake.main.t WHERE id = 1").await;
    assert_eq!(run(&ctx, "SELECT id, name FROM lake.main.t").await, ["2|b"]);
    assert_eq!(lake.version().await, "1.0");

    // A session with default settings keeps an existing catalog at its version.
    let ctx = SessionContext::new();
    lake.attach(&ctx, "").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (3, 'c')").await;
    assert_eq!(
        run(&ctx, "SELECT id, name FROM lake.main.t ORDER BY id").await,
        ["2|b", "3|c"]
    );
    assert_eq!(lake.version().await, "1.0");

    let mismatch = lake.attach_error("DUCKLAKE_VERSION '1.1'").await;
    assert!(
        mismatch.contains("catalog version is 1.0, but version 1.1 was requested")
            && mismatch.contains("set AUTOMATIC_MIGRATION to TRUE"),
        "{mismatch}"
    );
    assert_eq!(lake.version().await, "1.0");

    // Pinning the current version never migrates.
    lake.attach(
        &SessionContext::new(),
        "DUCKLAKE_VERSION '1.0', AUTOMATIC_MIGRATION true",
    )
    .await;
    assert_eq!(lake.version().await, "1.0");

    let ctx = SessionContext::new();
    lake.attach(&ctx, "AUTOMATIC_MIGRATION true").await;
    assert_eq!(lake.version().await, "1.1");
    assert_eq!(
        run(&ctx, "SELECT id, name FROM lake.main.t ORDER BY id").await,
        ["2|b", "3|c"]
    );
    run(&ctx, "INSERT INTO lake.main.t VALUES (4, 'd')").await;
    run(&ctx, "DELETE FROM lake.main.t WHERE id = 2").await;
    run(&ctx, "UPDATE lake.main.t SET name = 'cc' WHERE id = 3").await;
    assert_eq!(
        run(&ctx, "SELECT id, name FROM lake.main.t ORDER BY id").await,
        ["3|cc", "4|d"]
    );
    // A table created before the migration keeps its now-reserved column.
    run(&ctx, "INSERT INTO lake.main.legacy VALUES (7)").await;
    assert_eq!(run(&ctx, "SELECT * FROM lake.main.legacy").await, ["7"]);

    for sql in [
        "CREATE TABLE lake.main.bad (_ducklake_x INT)",
        "CREATE TABLE lake.main.bad AS SELECT 1 AS _DuckLake_x",
        "ALTER TABLE lake.main.t ADD COLUMN _DUCKLAKE_y INT",
        "ALTER TABLE lake.main.t RENAME COLUMN name TO _ducklake_z",
    ] {
        let reserved = error(&ctx, sql).await;
        assert!(
            reserved.contains("is reserved by DuckLake for internal use"),
            "{sql}: {reserved}"
        );
    }
    let downgrade = lake.attach_error("DUCKLAKE_VERSION '1.0'").await;
    assert!(
        downgrade.contains(
            "DuckLake catalog version is '1.1', which is newer than the requested version \
             '1.0'. Cannot downgrade a DuckLake catalog."
        ),
        "{downgrade}"
    );

    // Migrating again is a no-op, and the data written after it is intact.
    let ctx = SessionContext::new();
    lake.attach(&ctx, "AUTOMATIC_MIGRATION true").await;
    assert_eq!(lake.version().await, "1.1");
    assert_eq!(
        run(&ctx, "SELECT id, name FROM lake.main.t ORDER BY id").await,
        ["3|cc", "4|d"]
    );

    // Names that only resemble the reserved ones stay usable in 1.1.
    run(
        &ctx,
        "CREATE TABLE lake.main.fine (ducklake_x INT, row_id INT)",
    )
    .await;
    run(&ctx, "INSERT INTO lake.main.fine VALUES (1, 2)").await;
    assert_eq!(run(&ctx, "SELECT * FROM lake.main.fine").await, ["1|2"]);
}

async fn migration_stops_on_a_colliding_inlined_column(backend: Backend) {
    let lake = Lake::new(backend);
    let ctx = v1_0_session().await;
    lake.attach(&ctx, "").await;
    run(&ctx, "CREATE TABLE lake.main.clash (_ducklake_row_id INT)").await;
    run(&ctx, "INSERT INTO lake.main.clash VALUES (42)").await;

    let collision = lake.attach_error("AUTOMATIC_MIGRATION true").await;
    assert!(
        collision.contains(
            "table clash has a column _ducklake_row_id colliding with the renamed metadata column"
        ),
        "{collision}"
    );

    // Nothing was migrated: the catalog is still a working 1.0 catalog.
    assert_eq!(lake.version().await, "1.0");
    let ctx = SessionContext::new();
    lake.attach(&ctx, "").await;
    run(&ctx, "INSERT INTO lake.main.clash VALUES (43)").await;
    assert_eq!(
        run(&ctx, "SELECT * FROM lake.main.clash ORDER BY 1").await,
        ["42", "43"]
    );
}

#[tokio::test]
async fn sqlite_new_catalogs_use_the_requested_version() {
    new_catalogs_use_the_requested_version(Backend::Sqlite).await;
}

#[tokio::test]
async fn sqlite_v1_0_catalog_migrates_only_on_request() {
    v1_0_catalog_migrates_only_on_request(Backend::Sqlite).await;
}

#[tokio::test]
async fn sqlite_migration_stops_on_a_colliding_inlined_column() {
    migration_stops_on_a_colliding_inlined_column(Backend::Sqlite).await;
}

#[tokio::test]
async fn sqlite_migration_renames_inlined_system_columns() {
    let lake = Lake::new(Backend::Sqlite);
    let ctx = v1_0_session().await;
    lake.attach(&ctx, "").await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT)").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (1)").await;

    let inlined_columns = || {
        let conn = rusqlite::Connection::open(lake.catalog()).unwrap();
        let table: String = conn
            .query_row(
                "SELECT table_name FROM ducklake_inlined_data_tables",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let mut stmt = conn
            .prepare(&format!("SELECT name FROM pragma_table_info('{table}')"))
            .unwrap();
        stmt.query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    assert_eq!(
        inlined_columns(),
        ["row_id", "begin_snapshot", "end_snapshot", "id"]
    );

    lake.attach(&SessionContext::new(), "AUTOMATIC_MIGRATION true")
        .await;
    assert_eq!(
        inlined_columns(),
        [
            "_ducklake_row_id",
            "_ducklake_begin_snapshot",
            "_ducklake_end_snapshot",
            "id"
        ]
    );

    let conn = rusqlite::Connection::open(lake.catalog()).unwrap();
    let added: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('ducklake_data_file') \
             WHERE name = 'row_group_count'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(added, 1);
    conn.query_row("SELECT COUNT(*) FROM ducklake_view_column_tag", [], |row| {
        row.get::<_, i64>(0)
    })
    .unwrap();
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn duckdb_file_new_catalogs_use_the_requested_version() {
    new_catalogs_use_the_requested_version(Backend::DuckDb).await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn duckdb_file_v1_0_catalog_migrates_only_on_request() {
    v1_0_catalog_migrates_only_on_request(Backend::DuckDb).await;
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn duckdb_file_migration_stops_on_a_colliding_inlined_column() {
    migration_stops_on_a_colliding_inlined_column(Backend::DuckDb).await;
}

/// Inlined rows stay readable across later schema changes, and one table
/// keeps one inlined data table until its own columns change.
async fn inlined_rows_survive_later_schema_changes(backend: Backend, version: &str) {
    let lake = Lake::new(backend);
    let ctx = SessionContext::new();
    lake.attach(&ctx, &format!("DUCKLAKE_VERSION '{version}'"))
        .await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT, name VARCHAR)").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (1, 'a')").await;
    run(&ctx, "CREATE TABLE lake.main.other (x INT)").await;
    assert_eq!(run(&ctx, "SELECT id, name FROM lake.main.t").await, ["1|a"]);

    run(&ctx, "INSERT INTO lake.main.t VALUES (2, 'b')").await;
    run(&ctx, "CREATE TABLE lake.main.another (x INT)").await;
    run(&ctx, "INSERT INTO lake.main.other VALUES (9)").await;
    assert_eq!(
        run(&ctx, "SELECT id, name FROM lake.main.t ORDER BY id").await,
        ["1|a", "2|b"]
    );

    run(&ctx, "ALTER TABLE lake.main.t ADD COLUMN extra INT").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (3, 'c', 30)").await;
    run(&ctx, "CREATE TABLE lake.main.last (x INT)").await;
    run(&ctx, "DELETE FROM lake.main.t WHERE id = 1").await;
    assert_eq!(
        run(&ctx, "SELECT id, name, extra FROM lake.main.t ORDER BY id").await,
        ["2|b|", "3|c|30"]
    );
    assert_eq!(run(&ctx, "SELECT x FROM lake.main.other").await, ["9"]);

    // A new session resolves the same tables from the catalog alone.
    let ctx = SessionContext::new();
    lake.attach(&ctx, "").await;
    assert_eq!(
        run(&ctx, "SELECT id, name, extra FROM lake.main.t ORDER BY id").await,
        ["2|b|", "3|c|30"]
    );
}

#[tokio::test]
async fn sqlite_inlined_rows_survive_later_schema_changes() {
    for version in ["1.0", "1.1"] {
        inlined_rows_survive_later_schema_changes(Backend::Sqlite, version).await;
    }
}

#[cfg(feature = "duckdb")]
#[tokio::test]
async fn duckdb_file_inlined_rows_survive_later_schema_changes() {
    for version in ["1.0", "1.1"] {
        inlined_rows_survive_later_schema_changes(Backend::DuckDb, version).await;
    }
}

#[tokio::test]
async fn sqlite_schema_versions_are_recorded_per_table_change() {
    let lake = Lake::new(Backend::Sqlite);
    let ctx = SessionContext::new();
    lake.attach(&ctx, "").await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT)").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (1)").await;
    run(&ctx, "CREATE TABLE lake.main.other (x INT)").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (2)").await;
    run(&ctx, "ALTER TABLE lake.main.t ADD COLUMN extra INT").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (3, 30)").await;

    let conn = rusqlite::Connection::open(lake.catalog()).unwrap();
    let rows = |sql: &str| -> Vec<String> {
        let mut stmt = conn.prepare(sql).unwrap();
        stmt.query_map([], |row| row.get::<_, String>(0))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    // Snapshot 1 creates t, 3 creates other, 5 adds the column.
    assert_eq!(
        rows(
            "SELECT table_id || ':' || begin_snapshot || ':' || schema_version \
             FROM ducklake_schema_versions ORDER BY begin_snapshot, table_id"
        ),
        ["1:1:1", "2:3:2", "1:5:3"]
    );
    // Unrelated DDL does not start a new inlined table; the column change does.
    assert_eq!(
        rows(
            "SELECT table_name FROM ducklake_inlined_data_tables \
             WHERE table_id = 1 ORDER BY schema_version"
        ),
        ["ducklake_inlined_data_1_1", "ducklake_inlined_data_1_3"]
    );
}

/// Catalogs written before schema versions were recorded have none, and
/// register inlined tables under the catalog-wide schema version.
#[tokio::test]
async fn sqlite_reads_inlined_rows_without_recorded_schema_versions() {
    let lake = Lake::new(Backend::Sqlite);
    let ctx = SessionContext::new();
    lake.attach(&ctx, "").await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT)").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (1)").await;
    run(&ctx, "CREATE TABLE lake.main.other (x INT)").await;
    rusqlite::Connection::open(lake.catalog())
        .unwrap()
        .execute("DELETE FROM ducklake_schema_versions", [])
        .unwrap();

    let ctx = SessionContext::new();
    lake.attach(&ctx, "").await;
    assert_eq!(run(&ctx, "SELECT id FROM lake.main.t").await, ["1"]);
    run(&ctx, "INSERT INTO lake.main.t VALUES (2)").await;
    run(&ctx, "CREATE TABLE lake.main.third (x INT)").await;
    run(&ctx, "ALTER TABLE lake.main.t ADD COLUMN extra INT").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (3, 30)").await;
    assert_eq!(
        run(&ctx, "SELECT id, extra FROM lake.main.t ORDER BY id").await,
        ["1|", "2|", "3|30"]
    );
}

/// DuckLake 1.1 catalogs record row group counts and exact-bound flags; a
/// 1.0 catalog has no such columns and keeps working.
#[tokio::test]
async fn sqlite_v1_1_file_metadata_columns_are_written() {
    for version in ["1.0", "1.1"] {
        let lake = Lake::new(Backend::Sqlite);
        let ctx = SessionContext::new();
        // Row limit 0 keeps the rows out of the catalog, in Parquet files.
        let attach = lake
            .attach_sql(&format!("DUCKLAKE_VERSION '{version}'"))
            .replace("DATA_INLINING_ROW_LIMIT 10", "DATA_INLINING_ROW_LIMIT 0");
        run(&ctx, &attach).await;
        run(&ctx, "CREATE TABLE lake.main.t (id INT, name VARCHAR)").await;
        run(&ctx, "INSERT INTO lake.main.t VALUES (1, 'a'), (2, 'b')").await;
        run(&ctx, "INSERT INTO lake.main.t VALUES (3, 'c')").await;
        run(&ctx, "DELETE FROM lake.main.t WHERE id = 2").await;
        // An added file of two row groups.
        let added = lake.dir.path().join("added.parquet");
        ctx.sql(&format!(
            "COPY (SELECT CAST(column1 AS INT) AS id, column2 AS name \
                   FROM (VALUES (4, 'd'), (5, 'e'))) \
             TO '{}' STORED AS PARQUET OPTIONS ('format.max_row_group_size' '1')",
            added.display()
        ))
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
        run(
            &ctx,
            &format!(
                "SELECT * FROM ducklake_add_data_files('lake', 't', '{}')",
                added.display()
            ),
        )
        .await;
        assert_eq!(
            run(&ctx, "SELECT id, name FROM lake.main.t ORDER BY id").await,
            ["1|a", "3|c", "4|d", "5|e"]
        );

        let conn = rusqlite::Connection::open(lake.catalog()).unwrap();
        let rows = |sql: &str| -> Vec<String> {
            let mut stmt = conn.prepare(sql).unwrap();
            stmt.query_map([], |row| row.get::<_, String>(0))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap()
        };
        if version == "1.0" {
            assert_eq!(
                rows(
                    "SELECT name FROM pragma_table_info('ducklake_data_file') \
                      WHERE name = 'row_group_count'"
                ),
                Vec::<String>::new()
            );
            continue;
        }
        assert_eq!(
            rows(
                "SELECT CAST(row_group_count AS TEXT) FROM ducklake_data_file ORDER BY data_file_id"
            ),
            ["1", "1", "2"]
        );
        assert_eq!(
            rows(
                "SELECT DISTINCT COALESCE(CAST(min_is_exact AS TEXT), 'null') || ':' || \
                        COALESCE(CAST(max_is_exact AS TEXT), 'null') \
                 FROM ducklake_file_column_stats"
            ),
            ["1:1"]
        );
        assert_eq!(
            rows(
                "SELECT column_id || ':' || min_value || ':' || max_value || ':' || \
                        min_is_exact || ':' || max_is_exact \
                 FROM ducklake_table_column_stats ORDER BY column_id"
            ),
            ["1:1:3:1:1", "2:a:c:1:1"]
        );
        assert_eq!(
            rows(
                "SELECT format || ':' || COALESCE(CAST(row_group_count AS TEXT), 'null') \
                 FROM ducklake_delete_file"
            )
            .len(),
            1
        );
    }
}
