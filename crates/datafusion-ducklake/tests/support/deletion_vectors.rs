//! Deletion vector files that hold the deletes of several snapshots
//! (DuckLake 1.1).

use datafusion_ducklake_provider::datafusion::prelude::SessionContext;
use tempfile::TempDir;

use super::nested_schema::{attach_sql, catalog_rows, duckdb_rows, run};

const INLINING: &str = ", DATA_INLINING_ROW_LIMIT 5";

/// The live row count of `table` at `snapshot`, read by a new session.
async fn count_at(dir: &TempDir, table: &str, snapshot: &str) -> Vec<String> {
    let ctx = SessionContext::new();
    run(
        &ctx,
        &attach_sql(dir, &format!("{INLINING}, SNAPSHOT_VERSION {snapshot}")),
    )
    .await;
    run(&ctx, &format!("SELECT count(*) FROM lake.main.{table}")).await
}

fn delete_files(dir: &TempDir) -> Vec<String> {
    catalog_rows(
        dir,
        "SELECT format || ':' || delete_count || ':' || begin_snapshot || ':' || path \
         FROM ducklake_delete_file WHERE end_snapshot IS NULL ORDER BY delete_file_id",
    )
}

#[tokio::test]
async fn flushed_deletes_of_several_snapshots_share_one_puffin_file() {
    let dir = TempDir::new().unwrap();
    let ctx = SessionContext::new();
    run(&ctx, &attach_sql(&dir, INLINING)).await;
    run(
        &ctx,
        "CALL lake.set_option('write_deletion_vectors', 'true')",
    )
    .await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT)").await;
    run(
        &ctx,
        "INSERT INTO lake.main.t SELECT CAST(value AS INT) FROM generate_series(1, 20)",
    )
    .await;
    run(&ctx, "DELETE FROM lake.main.t WHERE id = 1").await;
    let first_delete = catalog_rows(
        &dir,
        "SELECT CAST(max(snapshot_id) AS TEXT) FROM ducklake_snapshot",
    )
    .remove(0);
    run(&ctx, "DELETE FROM lake.main.t WHERE id IN (2, 3)").await;
    run(&ctx, "CALL ducklake_flush_inlined_data('lake')").await;

    let files = delete_files(&dir);
    assert_eq!(files.len(), 1, "{files:?}");
    let fields = files[0].splitn(4, ':').collect::<Vec<_>>();
    assert_eq!(fields[..3], ["puffin", "3", first_delete.as_str()]);
    let data_dir = dir.path().join("data");
    let path = walk(&data_dir)
        .into_iter()
        .find(|path| path.ends_with(fields[3].rsplit('/').next().unwrap()))
        .unwrap_or_else(|| panic!("delete file {} not found", fields[3]));
    let bytes = std::fs::read(path).unwrap();
    assert_eq!(&bytes[..4], b"PFA1");
    assert_eq!(&bytes[bytes.len() - 4..], b"PFA1");

    assert_eq!(run(&ctx, "SELECT count(*) FROM lake.main.t").await, ["17"]);
    assert_eq!(count_at(&dir, "t", &first_delete).await, ["19"]);

    if let Some(rows) = duckdb_rows(
        &dir,
        &format!(
            "SELECT count(*) FROM lake.t; \
             SELECT count(*) FROM lake.t AT (VERSION => {first_delete}); \
             SELECT count(*) FROM lake.t WHERE id IN (1, 2, 3);"
        ),
    ) {
        assert_eq!(rows, ["17", "19", "0"]);
    }
}

#[tokio::test]
async fn reads_duckdb_puffin_file_with_several_snapshots() {
    let dir = TempDir::new().unwrap();
    // Create the catalog, then let DuckDB write the table and its deletes.
    run(&SessionContext::new(), &attach_sql(&dir, INLINING)).await;
    let Some(_) = duckdb_rows(
        &dir,
        "CALL lake.set_option('write_deletion_vectors', true); \
         CALL lake.set_option('data_inlining_row_limit', 5); \
         CREATE TABLE lake.d AS SELECT range::INTEGER AS id FROM range(20); \
         DELETE FROM lake.d WHERE id = 1; \
         DELETE FROM lake.d WHERE id IN (2, 3); \
         CALL ducklake_flush_inlined_data('lake');",
    ) else {
        return;
    };

    let files = delete_files(&dir);
    assert_eq!(files.len(), 1, "{files:?}");
    let fields = files[0].splitn(4, ':').collect::<Vec<_>>();
    assert_eq!(fields[..2], ["puffin", "3"]);
    let first_delete = fields[2];

    let ctx = SessionContext::new();
    run(&ctx, &attach_sql(&dir, INLINING)).await;
    assert_eq!(run(&ctx, "SELECT count(*) FROM lake.main.d").await, ["17"]);
    assert_eq!(
        run(
            &ctx,
            "SELECT count(*) FROM lake.main.d WHERE id IN (1, 2, 3)"
        )
        .await,
        ["0"]
    );
    assert_eq!(count_at(&dir, "d", first_delete).await, ["19"]);

    // A later delete of ours keeps the earlier deletes.
    run(&ctx, "DELETE FROM lake.main.d WHERE id = 4").await;
    assert_eq!(run(&ctx, "SELECT count(*) FROM lake.main.d").await, ["16"]);
    assert_eq!(
        duckdb_rows(&dir, "SELECT count(*) FROM lake.d;").unwrap(),
        ["16"]
    );
}

fn walk(dir: &std::path::Path) -> Vec<String> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            files.extend(walk(&path));
        } else {
            files.push(path.display().to_string());
        }
    }
    files
}
