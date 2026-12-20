//! Nested schemas (DuckLake 1.1), addressed by path or by dotted schema name.

use std::process::Command;

use datafusion_ducklake_provider::datafusion::arrow::util::display::array_value_to_string;
use datafusion_ducklake_provider::datafusion::prelude::SessionContext;
use datafusion_ducklake_provider::ducklake_sql;
use tempfile::TempDir;

pub(super) async fn run(ctx: &SessionContext, sql: &str) -> Vec<String> {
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

pub(super) async fn error(ctx: &SessionContext, sql: &str) -> String {
    match ducklake_sql(ctx, sql).await {
        Ok(frame) => match frame.collect().await {
            Ok(_) => panic!("{sql} should fail"),
            Err(err) => err.to_string(),
        },
        Err(err) => err.to_string(),
    }
}

pub(super) fn attach_sql(dir: &TempDir, options: &str) -> String {
    format!(
        "ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'{options})",
        dir.path().join("catalog.ducklake").display(),
        dir.path().join("data").display()
    )
}

pub(super) fn schema_names(ctx: &SessionContext) -> Vec<String> {
    ctx.catalog("lake").unwrap().schema_names()
}

pub(super) fn catalog_rows(dir: &TempDir, sql: &str) -> Vec<String> {
    let conn = rusqlite::Connection::open(dir.path().join("catalog.ducklake")).unwrap();
    let mut stmt = conn.prepare(sql).unwrap();
    stmt.query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

/// Runs `sql` in the DuckDB CLI against the catalog, or returns `None` when
/// the CLI or its extensions are not available.
pub(super) fn duckdb_rows(dir: &TempDir, sql: &str) -> Option<Vec<String>> {
    let script = format!(
        "LOAD ducklake; LOAD sqlite; ATTACH 'ducklake:sqlite:{}' AS lake (DATA_PATH '{}'); {sql}",
        dir.path().join("catalog.ducklake").display(),
        dir.path().join("data").display()
    );
    let output = Command::new("duckdb")
        .args(["-no-init", "-batch", "-csv", "-noheader", "-c", &script])
        .output()
        .ok()?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).to_string();
        if stderr.contains("not found") || stderr.contains("Failed to load") {
            eprintln!("skipping DuckDB cross-check: {stderr}");
            return None;
        }
        panic!("duckdb failed for {sql}: {stderr}");
    }
    Some(
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(str::to_string)
            .collect(),
    )
}

#[tokio::test]
async fn nested_schemas_are_created_read_and_dropped() {
    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new();
    run(&ctx, &attach_sql(&dir, "")).await;

    run(&ctx, "CREATE SCHEMA lake.sales").await;
    run(&ctx, "CREATE SCHEMA lake.sales.europe").await;
    run(&ctx, "CREATE SCHEMA lake.sales.europe.north").await;
    run(&ctx, "CREATE SCHEMA IF NOT EXISTS lake.sales.europe").await;
    assert!(
        error(&ctx, "CREATE SCHEMA lake.sales.europe")
            .await
            .contains("already exists")
    );
    assert!(
        error(&ctx, "CREATE SCHEMA lake.missing.child")
            .await
            .contains("Schema with name missing does not exist")
    );

    // The path and the dotted schema name address the same table.
    run(
        &ctx,
        "CREATE TABLE lake.sales.europe.orders (id INT, v VARCHAR)",
    )
    .await;
    run(
        &ctx,
        "INSERT INTO lake.sales.europe.orders VALUES (1, 'a'), (2, 'b')",
    )
    .await;
    run(
        &ctx,
        "INSERT INTO lake.\"sales.europe\".orders VALUES (3, 'c')",
    )
    .await;
    run(
        &ctx,
        "CREATE TABLE lake.sales.europe.north.t AS SELECT 7 AS i",
    )
    .await;
    let expected = ["1|a", "2|b", "3|c"];
    assert_eq!(
        run(
            &ctx,
            "SELECT id, v FROM lake.sales.europe.orders ORDER BY id"
        )
        .await,
        expected
    );
    assert_eq!(
        run(
            &ctx,
            "SELECT o.id, o.v FROM lake.\"sales.europe\".orders o ORDER BY 1"
        )
        .await,
        expected
    );
    run(
        &ctx,
        "UPDATE lake.sales.europe.orders SET v = 'z' WHERE id = 2",
    )
    .await;
    run(&ctx, "DELETE FROM lake.sales.europe.orders WHERE id = 1").await;
    assert_eq!(
        run(
            &ctx,
            "SELECT id, v FROM lake.sales.europe.orders ORDER BY id"
        )
        .await,
        ["2|z", "3|c"]
    );

    assert_eq!(
        catalog_rows(
            &dir,
            "SELECT c.schema_name || '<' || p.schema_name FROM ducklake_schema c \
             JOIN ducklake_schema p ON c.parent_schema_id = p.schema_id ORDER BY 1"
        ),
        ["europe<sales", "north<europe"]
    );
    assert_eq!(
        catalog_rows(
            &dir,
            "SELECT changes_made FROM ducklake_snapshot_changes \
             WHERE changes_made LIKE 'created_%' ORDER BY snapshot_id"
        )[..5],
        [
            "created_schema:\"main\"",
            "created_schema:\"sales\"",
            "created_schema:\"sales\".\"europe\"",
            "created_schema:\"sales\".\"europe\".\"north\"",
            "created_table:\"sales\".\"europe\".\"orders\"",
        ]
    );

    // A second session sees the nested schemas under their dotted names.
    let reader = SessionContext::new();
    run(&reader, &attach_sql(&dir, "")).await;
    assert_eq!(
        run(&reader, "SELECT i FROM lake.sales.europe.north.t").await,
        ["7"]
    );
    assert_eq!(
        schema_names(&reader),
        ["main", "sales", "sales.europe", "sales.europe.north"]
    );

    if let Some(rows) = duckdb_rows(
        &dir,
        "SELECT id, v FROM lake.sales.europe.orders ORDER BY id; \
         SELECT i FROM lake.sales.europe.north.t; \
         CREATE SCHEMA lake.sales.asia; \
         CREATE TABLE lake.sales.asia.t AS SELECT 42 AS i;",
    ) {
        assert_eq!(rows, ["2,z", "3,c", "7"]);
        let reader = SessionContext::new();
        run(&reader, &attach_sql(&dir, "")).await;
        assert_eq!(
            run(&reader, "SELECT i FROM lake.sales.asia.t").await,
            ["42"]
        );
    }

    // A schema with nested schemas is dropped only with CASCADE.
    assert!(
        error(&ctx, "DROP SCHEMA lake.sales.europe")
            .await
            .contains("not empty")
    );
    run(&ctx, "DROP SCHEMA lake.sales.europe CASCADE").await;
    assert!(
        error(&ctx, "SELECT * FROM lake.sales.europe.north.t")
            .await
            .contains("not found")
    );
    assert_eq!(
        catalog_rows(
            &dir,
            "SELECT schema_name FROM ducklake_schema \
             WHERE end_snapshot IS NULL AND parent_schema_id IS NOT NULL ORDER BY 1"
        )
        .iter()
        .filter(|name| name.as_str() != "asia")
        .count(),
        0
    );
    assert!(
        !schema_names(&ctx)
            .iter()
            .any(|name| name.starts_with("sales.europe"))
    );
    run(&ctx, "DROP SCHEMA IF EXISTS lake.sales.europe").await;
    run(&ctx, "DROP SCHEMA lake.sales CASCADE").await;
    assert_eq!(schema_names(&ctx), ["main"]);
}

#[tokio::test]
async fn nested_schemas_need_a_v1_1_catalog() {
    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new();
    run(&ctx, &attach_sql(&dir, ", DUCKLAKE_VERSION '1.0'")).await;
    run(&ctx, "CREATE SCHEMA lake.s1").await;
    assert!(
        error(&ctx, "CREATE SCHEMA lake.s1.child")
            .await
            .contains("DuckLake 1.0 does not support nested schemas")
    );
    assert_eq!(schema_names(&ctx), ["main", "s1"]);
}

/// A schema that is not nested may have a dot in its name.
#[tokio::test]
async fn dotted_schema_names_stay_plain_schemas() {
    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new();
    run(&ctx, &attach_sql(&dir, "")).await;
    run(&ctx, "CREATE SCHEMA lake.\"a.b\"").await;
    run(&ctx, "CREATE TABLE lake.\"a.b\".t AS SELECT 3 AS i").await;
    assert_eq!(run(&ctx, "SELECT i FROM lake.\"a.b\".t").await, ["3"]);
    assert_eq!(
        catalog_rows(
            &dir,
            "SELECT schema_name || ':' || coalesce(parent_schema_id, -1) FROM ducklake_schema \
             WHERE schema_name <> 'main'"
        ),
        ["a.b:-1"]
    );
    // The dotted name is taken, so a nested schema of that name is refused.
    run(&ctx, "CREATE SCHEMA lake.a").await;
    assert!(
        error(&ctx, "CREATE SCHEMA lake.a.b")
            .await
            .contains("already exists")
    );
    run(&ctx, "DROP SCHEMA lake.\"a.b\" CASCADE").await;
    assert_eq!(schema_names(&ctx), ["a", "main"]);
}

/// The `NULL` and `TIMESTAMPTZ_NS` column types need a DuckLake 1.1 catalog.
#[tokio::test]
async fn v1_1_column_types_round_trip_with_duckdb() {
    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new();
    run(&ctx, &attach_sql(&dir, "")).await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT)").await;
    run(&ctx, "ALTER TABLE lake.main.t ADD COLUMN at TIMESTAMPTZ_NS").await;
    run(&ctx, "ALTER TABLE lake.main.t ADD COLUMN nothing \"NULL\"").await;
    run(
        &ctx,
        "INSERT INTO lake.main.t VALUES \
         (1, TIMESTAMP '2024-05-06 07:08:09.123456789+00', NULL), (2, NULL, NULL)",
    )
    .await;
    assert_eq!(
        catalog_rows(
            &dir,
            "SELECT column_name || ':' || column_type FROM ducklake_column ORDER BY column_id"
        ),
        ["id:int32", "at:timestamptz_ns", "nothing:null"]
    );
    let expected = ["1|2024-05-06T07:08:09.123456789Z|", "2||"];
    assert_eq!(
        run(&ctx, "SELECT id, at, nothing FROM lake.main.t ORDER BY id").await,
        expected
    );
    assert_eq!(
        run(
            &ctx,
            "SELECT id FROM lake.main.t WHERE at > TIMESTAMP '2024-05-06 07:08:09.123456000+00'"
        )
        .await,
        ["1"]
    );

    if let Some(rows) = duckdb_rows(
        &dir,
        "SET TimeZone = 'UTC'; \
         SELECT id, \"at\"::VARCHAR, nothing, typeof(\"at\"), typeof(nothing) \
         FROM lake.t ORDER BY id; \
         INSERT INTO lake.t VALUES (3, '2025-01-02 03:04:05.000000001+00', NULL);",
    ) {
        assert_eq!(
            rows,
            [
                "1,2024-05-06 07:08:09.123456789+00,NULL,TIMESTAMPTZ_NS,\"\"\"NULL\"\"\"",
                "2,NULL,NULL,TIMESTAMPTZ_NS,\"\"\"NULL\"\"\""
            ]
        );
        let reader = SessionContext::new();
        run(&reader, &attach_sql(&dir, "")).await;
        assert_eq!(
            run(
                &reader,
                "SELECT id, at, nothing FROM lake.main.t WHERE id = 3"
            )
            .await,
            ["3|2025-01-02T03:04:05.000000001Z|"]
        );
    }
}

/// DuckDB inlines `TIMESTAMPTZ_NS` and `NULL` values in a DuckDB catalog
/// with their own types.
#[cfg(feature = "duckdb")]
#[tokio::test]
async fn v1_1_column_types_inlined_in_a_duckdb_catalog_are_read() {
    let dir = TempDir::new().unwrap();
    let catalog = dir.path().join("catalog.ducklake");
    let script = format!(
        "SET TimeZone = 'UTC'; \
         ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 10); \
         CREATE TABLE lake.t (id INT, \"at\" TIMESTAMPTZ_NS, nothing \"NULL\"); \
         INSERT INTO lake.t VALUES \
           (1, '2024-05-06 07:08:09.123456789+00', NULL), (2, NULL, NULL); \
         SELECT COUNT(*) FROM __ducklake_metadata_lake.ducklake_data_file;",
        catalog.display(),
        dir.path().join("data").display()
    );
    let Ok(output) = Command::new("duckdb")
        .args(["-no-init", "-batch", "-csv", "-noheader", "-c", &script])
        .output()
    else {
        eprintln!("skipping DuckDB cross-check: no duckdb CLI");
        return;
    };
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&output.stdout).trim(),
        "0",
        "DuckDB inlines the rows"
    );

    let ctx = SessionContext::new();
    run(
        &ctx,
        &format!(
            "ATTACH 'ducklake:duckdb:{}' AS lake (DATA_PATH '{}')",
            catalog.display(),
            dir.path().join("data").display()
        ),
    )
    .await;
    assert_eq!(
        run(&ctx, "SELECT id, at, nothing FROM lake.main.t ORDER BY id").await,
        ["1|2024-05-06T07:08:09.123456789Z|", "2||"]
    );
}

#[tokio::test]
async fn v1_1_column_types_are_refused_in_a_v1_0_catalog() {
    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new();
    run(&ctx, &attach_sql(&dir, ", DUCKLAKE_VERSION '1.0'")).await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT)").await;
    let message = error(&ctx, "ALTER TABLE lake.main.t ADD COLUMN at TIMESTAMPTZ_NS").await;
    assert!(
        message.contains(
            "DuckLake 1.0 does not support the TIMESTAMPTZ_NS type - attach with \
             AUTOMATIC_MIGRATION set to TRUE to migrate the catalog to a newer version"
        ),
        "{message}"
    );
    let message = error(&ctx, "CREATE TABLE lake.main.n AS SELECT NULL AS nothing").await;
    assert!(
        message.contains("DuckLake 1.0 does not support the NULL type"),
        "{message}"
    );
}

/// The epoch partition transforms count whole units since 1970.
#[tokio::test]
async fn epoch_partition_transforms_match_duckdb() {
    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new();
    run(&ctx, &attach_sql(&dir, ", DATA_INLINING_ROW_LIMIT 0")).await;
    run(
        &ctx,
        "CREATE TABLE lake.main.t (id INT, ts TIMESTAMP, v VARCHAR)",
    )
    .await;
    run(
        &ctx,
        "ALTER TABLE lake.main.t SET PARTITIONED BY \
         (epoch_year(ts), epoch_month(ts), epoch_day(ts), epoch_hour(ts))",
    )
    .await;
    assert!(
        error(
            &ctx,
            "ALTER TABLE lake.main.t SET PARTITIONED BY (epoch_day(v))"
        )
        .await
        .contains("Cannot partition by epoch_day(v)")
    );
    run(
        &ctx,
        "INSERT INTO lake.main.t VALUES \
         (1, TIMESTAMP '2020-03-01 05:30:00', 'a'), \
         (2, TIMESTAMP '1969-12-31 23:30:00', 'b'), \
         (3, TIMESTAMP '1970-01-01 00:00:00', 'c')",
    )
    .await;
    let partition_values = |dir: &TempDir| {
        let mut values = catalog_rows(
            dir,
            "SELECT group_concat(partition_value, ',') FROM ( \
             SELECT data_file_id, partition_value FROM ducklake_file_partition_value \
             ORDER BY data_file_id, partition_key_index) GROUP BY data_file_id",
        );
        values.sort();
        values
    };
    let expected = ["-1,-1,-1,-1", "0,0,0,0", "50,602,18322,439733"];
    assert_eq!(partition_values(&dir), expected);
    assert_eq!(
        catalog_rows(
            &dir,
            "SELECT transform FROM ducklake_partition_column ORDER BY partition_key_index"
        ),
        ["epoch_year", "epoch_month", "epoch_day", "epoch_hour"]
    );
    assert_eq!(
        run(
            &ctx,
            "SELECT id FROM lake.main.t WHERE ts = TIMESTAMP '2020-03-01 05:30:00'"
        )
        .await,
        ["1"]
    );

    // DuckDB writes the same rows to the same partitions.
    if let Some(rows) = duckdb_rows(
        &dir,
        "SELECT count(*) FROM lake.t WHERE ts >= TIMESTAMP '1970-01-01'; \
         CALL lake.set_option('data_inlining_row_limit', 0); \
         INSERT INTO lake.t SELECT id + 10, ts, v FROM lake.t;",
    ) {
        assert_eq!(rows, ["2"]);
        let mut twice = expected
            .iter()
            .flat_map(|value| [value.to_string(), value.to_string()])
            .collect::<Vec<_>>();
        twice.sort();
        assert_eq!(partition_values(&dir), twice);
        let reader = SessionContext::new();
        run(&reader, &attach_sql(&dir, "")).await;
        assert_eq!(
            run(&reader, "SELECT count(*) FROM lake.main.t").await,
            ["6"]
        );
    }

    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new();
    run(&ctx, &attach_sql(&dir, ", DUCKLAKE_VERSION '1.0'")).await;
    run(&ctx, "CREATE TABLE lake.main.t (ts TIMESTAMP)").await;
    let message = error(
        &ctx,
        "ALTER TABLE lake.main.t SET PARTITIONED BY (epoch_day(ts))",
    )
    .await;
    assert!(
        message.contains("DuckLake 1.0 does not support the epoch_day partition transform"),
        "{message}"
    );
}

/// `COMMENT ON COLUMN` of a view column is stored in `ducklake_view_column_tag`.
#[tokio::test]
async fn view_column_comments_are_stored_and_read_by_duckdb() {
    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new();
    run(&ctx, &attach_sql(&dir, "")).await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT, name VARCHAR)").await;
    run(
        &ctx,
        "CREATE VIEW lake.main.v AS SELECT id, name FROM lake.main.t",
    )
    .await;
    run(&ctx, "COMMENT ON COLUMN lake.main.v.name IS 'first'").await;
    run(&ctx, "COMMENT ON COLUMN lake.main.v.NAME IS 'second'").await;
    let tags = "SELECT column_name || '=' || coalesce(value, 'NULL') || '@' || \
                (end_snapshot IS NULL) FROM ducklake_view_column_tag \
                WHERE key = 'comment' ORDER BY begin_snapshot";
    assert_eq!(catalog_rows(&dir, tags), ["name=first@0", "name=second@1"]);
    let message = error(&ctx, "COMMENT ON COLUMN lake.main.v.missing IS 'x'").await;
    assert!(
        message.contains("does not have a column named missing"),
        "{message}"
    );

    if let Some(rows) = duckdb_rows(
        &dir,
        "SELECT column_name, comment FROM duckdb_columns() \
         WHERE database_name = 'lake' AND table_name = 'v' ORDER BY column_index; \
         COMMENT ON COLUMN lake.v.id IS 'from duckdb';",
    ) {
        assert_eq!(rows, ["id,NULL", "name,second"]);
        assert_eq!(
            catalog_rows(
                &dir,
                "SELECT column_name || '=' || value FROM ducklake_view_column_tag \
                 WHERE end_snapshot IS NULL ORDER BY column_name"
            ),
            ["id=from duckdb", "name=second"]
        );
    }
    run(&ctx, "COMMENT ON COLUMN lake.main.v.name IS NULL").await;
    assert_eq!(
        catalog_rows(
            &dir,
            "SELECT CAST(count(*) AS TEXT) FROM ducklake_view_column_tag \
             WHERE column_name = 'name' AND end_snapshot IS NULL AND value IS NOT NULL"
        ),
        ["0"]
    );

    // Dropping the view ends its column comments.
    run(&ctx, "DROP VIEW lake.main.v").await;
    assert_eq!(
        catalog_rows(
            &dir,
            "SELECT CAST(count(*) AS TEXT) FROM ducklake_view_column_tag WHERE end_snapshot IS NULL"
        ),
        ["0"]
    );

    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new();
    run(&ctx, &attach_sql(&dir, ", DUCKLAKE_VERSION '1.0'")).await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT)").await;
    run(
        &ctx,
        "CREATE VIEW lake.main.v AS SELECT id FROM lake.main.t",
    )
    .await;
    let message = error(&ctx, "COMMENT ON COLUMN lake.main.v.id IS 'x'").await;
    assert!(
        message.contains("DuckLake 1.0 does not support COMMENT ON COLUMN for views"),
        "{message}"
    );
}

/// A read-only session pinned to a snapshot of the catalog.
async fn pinned_reader(dir: &TempDir, snapshot: i64) -> SessionContext {
    let ctx = SessionContext::new();
    let options = format!(", READ_ONLY, SNAPSHOT_VERSION {snapshot}");
    run(&ctx, &attach_sql(dir, &options)).await;
    ctx
}

/// Number of live data files of the only table.
fn live_data_files(dir: &TempDir) -> String {
    catalog_rows(
        dir,
        "SELECT CAST(count(*) AS TEXT) FROM ducklake_data_file WHERE end_snapshot IS NULL",
    )
    .remove(0)
}

/// A 1.1 catalog merges files written before and after `ADD COLUMN` into
/// one file; a dropped column keeps the older files apart.
#[tokio::test]
async fn merge_adjacent_files_crosses_compatible_schema_versions() {
    for (version, merged_files) in [("1.1", "1"), ("1.0", "2")] {
        let dir = TempDir::new().unwrap();
        let ctx = SessionContext::new();
        let options = format!(", DATA_INLINING_ROW_LIMIT 0, DUCKLAKE_VERSION '{version}'");
        run(&ctx, &attach_sql(&dir, &options)).await;
        run(&ctx, "CREATE TABLE lake.main.t (id INT, name VARCHAR)").await;
        run(&ctx, "INSERT INTO lake.main.t VALUES (1, 'a')").await;
        run(&ctx, "INSERT INTO lake.main.t VALUES (2, 'b')").await;
        run(
            &ctx,
            "ALTER TABLE lake.main.t ADD COLUMN extra INT DEFAULT 7",
        )
        .await;
        run(&ctx, "INSERT INTO lake.main.t VALUES (3, 'c', 30)").await;
        run(&ctx, "INSERT INTO lake.main.t VALUES (4, 'd', 40)").await;
        assert_eq!(live_data_files(&dir), "4");
        run(&ctx, "CALL ducklake_merge_adjacent_files('lake')").await;
        assert_eq!(live_data_files(&dir), merged_files, "DuckLake {version}");
        let rows = ["1|a|7", "2|b|7", "3|c|30", "4|d|40"];
        let query = "SELECT id, name, extra FROM lake.main.t ORDER BY id";
        assert_eq!(run(&ctx, query).await, rows, "DuckLake {version}");
        // The rows as they were before the column was added.
        assert_eq!(
            run(
                &pinned_reader(&dir, 3).await,
                "SELECT * FROM lake.main.t ORDER BY id"
            )
            .await,
            ["1|a", "2|b"],
            "DuckLake {version}"
        );
        if let Some(duckdb) = duckdb_rows(&dir, "SELECT id, name, extra FROM lake.t ORDER BY id") {
            assert_eq!(
                duckdb,
                rows.map(|row| row.replace('|', ",")),
                "DuckLake {version}"
            );
        }
    }

    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new();
    run(&ctx, &attach_sql(&dir, ", DATA_INLINING_ROW_LIMIT 0")).await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT, name VARCHAR)").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (1, 'a')").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (2, 'b')").await;
    run(&ctx, "ALTER TABLE lake.main.t DROP COLUMN name").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (3)").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (4)").await;
    run(&ctx, "CALL ducklake_merge_adjacent_files('lake')").await;
    assert_eq!(live_data_files(&dir), "2");
    assert_eq!(
        run(
            &pinned_reader(&dir, 3).await,
            "SELECT * FROM lake.main.t ORDER BY id"
        )
        .await,
        ["1|a", "2|b"]
    );
}

#[tokio::test]
async fn nested_rows_are_inlined_with_an_explicit_row_limit() {
    for version in ["1.0", "1.1"] {
        let dir = TempDir::new().unwrap();
        let ctx = SessionContext::new();
        run(
            &ctx,
            &attach_sql(
                &dir,
                &format!(", DATA_INLINING_ROW_LIMIT 10, DUCKLAKE_VERSION '{version}'"),
            ),
        )
        .await;
        run(
            &ctx,
            "CREATE TABLE lake.main.nested (s STRUCT<a VARCHAR, b INT>, l INT[])",
        )
        .await;
        run(
            &ctx,
            "INSERT INTO lake.main.nested VALUES \
             (named_struct('a', CAST('x' AS VARCHAR), 'b', CAST(1 AS INT)), [1, 2])",
        )
        .await;

        assert_eq!(
            run(&ctx, "SELECT s['a'], s['b'], l FROM lake.main.nested").await,
            ["x|1|[1, 2]"],
            "version {version}"
        );
        assert_eq!(
            catalog_rows(
                &dir,
                "SELECT CAST(COUNT(*) AS TEXT) FROM ducklake_data_file"
            ),
            ["0"],
            "the row is inlined at version {version}"
        );
        if let Some(rows) = duckdb_rows(&dir, "SELECT s.a, s.b, l FROM lake.nested") {
            assert_eq!(rows, ["x,1,\"[1, 2]\""], "version {version}");
        }
    }
}
