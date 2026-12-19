//! DuckLake `variant` columns, cross-checked against the DuckDB CLI.

use datafusion_ducklake_provider::DuckLakeSessionContext;
use tempfile::TempDir;

use super::nested_schema::{attach_sql, catalog_rows, duckdb_rows, error, run};

/// Rows DuckDB writes as one value of each type it can hold in a variant.
const DUCKDB_VALUES: &str = "(1, 1.25::DECIMAL(9,2)::VARIANT), \
     (2, TIMESTAMP '2024-01-02 03:04:05.123456'::VARIANT), \
     (3, TIMESTAMPTZ '2024-01-02 03:04:05+00'::VARIANT), \
     (4, DATE '2024-05-06'::VARIANT), \
     (5, 'f81d4fae-7dec-11d0-a765-00a0c91e6bf6'::UUID::VARIANT), \
     (6, true::VARIANT), \
     (7, 3.5::DOUBLE::VARIANT), \
     (8, [{'k': 1}, {'k': 2, 'z': 'q'}]::VARIANT), \
     (9, NULL), \
     (10, 12345678901234::BIGINT::VARIANT), \
     (11, 'str'::VARIANT), \
     (12, {'a': 1, 'b': [1, 2, 3], 'c': {'d': 'x'}}::VARIANT)";

/// `to_json` of each row of [`DUCKDB_VALUES`].
const DUCKDB_VALUES_JSON: [&str; 12] = [
    "1|1.25",
    "2|\"2024-01-02T03:04:05.123456\"",
    "3|\"2024-01-02T03:04:05+00:00\"",
    "4|\"2024-05-06\"",
    "5|\"f81d4fae-7dec-11d0-a765-00a0c91e6bf6\"",
    "6|true",
    "7|3.5",
    "8|[{\"k\":1,\"z\":null},{\"k\":2,\"z\":\"q\"}]",
    "9|",
    "10|12345678901234",
    "11|\"str\"",
    "12|{\"a\":1,\"b\":[1,2,3],\"c\":{\"d\":\"x\"}}",
];

/// Reads variant values DuckDB wrote to data files and inlined in the catalog.
#[tokio::test]
async fn reads_variant_values_written_by_duckdb() {
    let dir = TempDir::new().unwrap();
    let setup = format!(
        "CALL lake.set_option('data_inlining_row_limit', 0); \
         CREATE TABLE lake.files (id INT, v VARIANT); \
         INSERT INTO lake.files VALUES {DUCKDB_VALUES}; \
         CALL lake.set_option('data_inlining_row_limit', 100); \
         CREATE TABLE lake.inlined (id INT, v VARIANT); \
         INSERT INTO lake.inlined VALUES {DUCKDB_VALUES};"
    );
    let Some(_) = duckdb_rows(&dir, &setup) else {
        return;
    };
    let ctx = DuckLakeSessionContext::new();
    run(&ctx, &attach_sql(&dir, "")).await;
    for table in ["files", "inlined"] {
        let rows = run(
            &ctx,
            &format!("SELECT id, to_json(v) FROM lake.main.{table} ORDER BY id"),
        )
        .await;
        assert_eq!(rows, DUCKDB_VALUES_JSON, "{table}");
        // Paths into a value, by function and by the `:` operator.
        let rows = run(
            &ctx,
            &format!(
                "SELECT variant_get(v, '$.a', 'BIGINT'), to_json(v:c), v:b[1]::BIGINT \
                 FROM lake.main.{table} WHERE id = 12"
            ),
        )
        .await;
        assert_eq!(rows, ["1|{\"d\":\"x\"}|2"], "{table}");
    }
}

/// The JSON DuckDB reads from a table, one `id|json` row each.
fn duckdb_json(dir: &TempDir, table: &str) -> Option<Vec<String>> {
    let rows = duckdb_rows(
        dir,
        &format!(
            "SELECT id || '|' || coalesce(v::JSON::VARCHAR, '') FROM lake.{table} ORDER BY id"
        ),
    )?;
    Some(rows.into_iter().map(|row| unquote_csv(&row)).collect())
}

/// Undoes the quoting of a CSV field.
fn unquote_csv(field: &str) -> String {
    match field
        .strip_prefix('"')
        .and_then(|field| field.strip_suffix('"'))
    {
        Some(quoted) => quoted.replace(r#""""#, r#"""#),
        None => field.to_string(),
    }
}

const WRITTEN_VALUES: &str = "(1, parse_json('{\"a\": 1, \"b\": \"x\"}')), \
     (2, NULL), \
     (3, parse_json('{\"a\": 5, \"b\": \"y\", \"l\": [1, 2]}')), \
     (4, parse_json('\"scalar\"')), \
     (5, parse_json('{\"a\": null, \"b\": \"z\"}')), \
     (6, parse_json('[1, 2.5, \"three\"]'))";

const WRITTEN_JSON: [&str; 6] = [
    "1|{\"a\":1,\"b\":\"x\"}",
    "2|",
    "3|{\"a\":5,\"b\":\"y\",\"l\":[1,2]}",
    "4|\"scalar\"",
    "5|{\"a\":null,\"b\":\"z\"}",
    "6|[1,2.5,\"three\"]",
];

/// Writes variant values to data files and inlines them, and has DuckDB
/// read them; then DuckDB writes to the same tables and the provider reads.
#[tokio::test]
async fn writes_variant_values_duckdb_reads() {
    let dir = TempDir::new().unwrap();
    let ctx = DuckLakeSessionContext::new();
    run(&ctx, &attach_sql(&dir, "")).await;
    run(&ctx, "CALL lake.set_option('data_inlining_row_limit', 0)").await;
    run(&ctx, "CREATE TABLE lake.main.files (id INT, v VARIANT)").await;
    run(
        &ctx,
        &format!("INSERT INTO lake.main.files VALUES {WRITTEN_VALUES}"),
    )
    .await;
    run(
        &ctx,
        "CREATE TABLE lake.main.copied AS SELECT id, v FROM lake.main.files",
    )
    .await;
    run(&ctx, "CALL lake.set_option('data_inlining_row_limit', 100)").await;
    run(&ctx, "CREATE TABLE lake.main.inlined (id INT, v VARIANT)").await;
    run(
        &ctx,
        &format!("INSERT INTO lake.main.inlined VALUES {WRITTEN_VALUES}"),
    )
    .await;

    for table in ["files", "copied", "inlined"] {
        let rows = run(
            &ctx,
            &format!(
                "SELECT id || '|' || coalesce(to_json(v), '') FROM lake.main.{table} ORDER BY id"
            ),
        )
        .await;
        assert_eq!(rows, WRITTEN_JSON, "{table}");
    }
    let inlined_files = catalog_rows(
        &dir,
        "SELECT CAST(count(*) AS TEXT) FROM ducklake_data_file f \
         JOIN ducklake_table t USING (table_id) WHERE t.table_name = 'inlined'",
    );
    assert_eq!(inlined_files, ["0"]);

    // Each shredded path has stats, as every value at it is shredded or
    // NULL. As in DuckDB, a row without the path, a variant null and a row
    // without a list each count one NULL.
    let stats = catalog_rows(
        &dir,
        "SELECT s.variant_path || '|' || s.shredded_type || '|' || s.value_count || '|' \
                || s.null_count || '|' || s.min_value || '|' || s.max_value \
         FROM ducklake_file_variant_stats s JOIN ducklake_table t USING (table_id) \
         WHERE t.table_name = 'files' ORDER BY s.variant_path",
    );
    // `parse_json` keeps small integers as int8.
    assert_eq!(
        stats,
        [
            "\"a\"|int8|2|4|1|5",
            "\"b\"|varchar|3|3|x|z",
            "\"l\".element|int8|2|5|1|2"
        ]
    );

    let Some(rows) = duckdb_json(&dir, "files") else {
        return;
    };
    let expected = [
        "1|{\"a\":1,\"b\":\"x\"}",
        "2|",
        "3|{\"a\":5,\"b\":\"y\",\"l\":[1,2]}",
        "4|\"scalar\"",
        "5|{\"a\":null,\"b\":\"z\"}",
        "6|[1,2.5,\"three\"]",
    ];
    for table in ["files", "copied", "inlined"] {
        assert_eq!(duckdb_json(&dir, table).unwrap(), expected, "{table}");
    }
    assert_eq!(rows, expected);
    // DuckDB prunes with the stats and still finds the row.
    assert_eq!(
        duckdb_rows(&dir, "SELECT id FROM lake.files WHERE v.b::VARCHAR = 'y'").unwrap(),
        ["3"]
    );

    // DuckDB appends to the tables; the provider reads both writers' rows.
    duckdb_rows(
        &dir,
        "INSERT INTO lake.files VALUES (7, {'b': 'w'}::VARIANT); \
         INSERT INTO lake.inlined VALUES (7, {'b': 'w'}::VARIANT);",
    )
    .unwrap();
    let ctx = DuckLakeSessionContext::new();
    run(&ctx, &attach_sql(&dir, "")).await;
    for table in ["files", "inlined"] {
        let rows = run(
            &ctx,
            &format!(
                "SELECT id || '|' || coalesce(to_json(v), '') FROM lake.main.{table} \
                 WHERE id >= 6 ORDER BY id"
            ),
        )
        .await;
        assert_eq!(rows, ["6|[1,2.5,\"three\"]", "7|{\"b\":\"w\"}"], "{table}");
    }
}

/// Compaction rewrites variant files and keeps their values.
#[tokio::test]
async fn compaction_keeps_variant_values() {
    let dir = TempDir::new().unwrap();
    let ctx = DuckLakeSessionContext::new();
    run(&ctx, &attach_sql(&dir, "")).await;
    run(&ctx, "CALL lake.set_option('data_inlining_row_limit', 0)").await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT, v VARIANT)").await;
    run(
        &ctx,
        "INSERT INTO lake.main.t VALUES (1, parse_json('{\"a\": 1}'))",
    )
    .await;
    run(
        &ctx,
        "INSERT INTO lake.main.t VALUES (2, parse_json('{\"a\": \"two\"}'))",
    )
    .await;
    run(&ctx, "CALL ducklake_merge_adjacent_files('lake')").await;
    let files = catalog_rows(
        &dir,
        "SELECT CAST(count(*) AS TEXT) FROM ducklake_data_file WHERE end_snapshot IS NULL",
    );
    assert_eq!(files, ["1"]);
    let rows = run(
        &ctx,
        "SELECT id || '|' || to_json(v) FROM lake.main.t ORDER BY id",
    )
    .await;
    assert_eq!(rows, ["1|{\"a\":1}", "2|{\"a\":\"two\"}"]);
    if let Some(rows) = duckdb_json(&dir, "t") {
        assert_eq!(rows, ["1|{\"a\":1}", "2|{\"a\":\"two\"}"]);
    }
}

/// Filters on a variant path skip the files whose shredded stats rule the
/// path out: the query succeeds with the other file deleted from disk.
#[tokio::test]
async fn variant_path_filters_prune_files() {
    let dir = TempDir::new().unwrap();
    let ctx = DuckLakeSessionContext::new();
    run(&ctx, &attach_sql(&dir, "")).await;
    run(&ctx, "CALL lake.set_option('data_inlining_row_limit', 0)").await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT, v VARIANT)").await;
    run(
        &ctx,
        "INSERT INTO lake.main.t VALUES (1, parse_json('{\"b\": \"a\", \"n\": 1}')), \
         (2, parse_json('{\"b\": \"c\", \"n\": 2}'))",
    )
    .await;
    run(
        &ctx,
        "INSERT INTO lake.main.t VALUES (3, parse_json('{\"b\": \"x\", \"n\": 30}'))",
    )
    .await;
    let second_file = catalog_rows(
        &dir,
        "SELECT path FROM ducklake_data_file ORDER BY data_file_id DESC LIMIT 1",
    );
    std::fs::remove_file(dir.path().join("data/main/t").join(&second_file[0])).unwrap();

    for filter in [
        "v:b::VARCHAR = 'c'",
        "variant_get(v, '$.b', 'VARCHAR') <= 'c'",
        "v:n::BIGINT < 10",
        "try_variant_get(v, '$.n', 'BIGINT') IN (1, 2)",
    ] {
        let rows = run(
            &ctx,
            &format!("SELECT count(*) FROM lake.main.t WHERE {filter}"),
        )
        .await;
        assert!(rows == ["1"] || rows == ["2"], "{filter}: {rows:?}");
    }
    // A filter the deleted file may match has to read it.
    let err = error(
        &ctx,
        "SELECT count(*) FROM lake.main.t WHERE v:b::VARCHAR = 'x'",
    )
    .await;
    assert!(
        err.contains("not found") || err.contains("No such file"),
        "{err}"
    );
}

/// Runs a script in the DuckDB CLI, or returns `None` when the CLI or its
/// extensions are not available.
#[cfg(feature = "duckdb")]
fn duckdb_script(script: &str) -> Option<Vec<String>> {
    let output = std::process::Command::new("duckdb")
        .args(["-no-init", "-batch", "-csv", "-noheader", "-c", script])
        .output()
        .ok()?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).to_string();
        if stderr.contains("not found") || stderr.contains("Failed to load") {
            eprintln!("skipping DuckDB cross-check: {stderr}");
            return None;
        }
        panic!("duckdb failed for {script}: {stderr}");
    }
    Some(
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(unquote_csv)
            .collect(),
    )
}

/// A DuckDB catalog keeps inlined variants in a native VARIANT column, which
/// the provider reads and writes through the Parquet Variant encoding.
#[cfg(feature = "duckdb")]
#[tokio::test]
async fn inlines_variant_values_natively_in_a_duckdb_catalog() {
    let dir = TempDir::new().unwrap();
    let catalog = dir.path().join("catalog.duckdb");
    let data = dir.path().join("data");
    let cli_attach = format!(
        "LOAD ducklake; ATTACH 'ducklake:{}' AS lake (DATA_PATH '{}', DATA_INLINING_ROW_LIMIT 100);",
        catalog.display(),
        data.display()
    );
    let Some(_) = duckdb_script(&format!(
        "{cli_attach} CREATE TABLE lake.t (id INT, v VARIANT); INSERT INTO lake.t VALUES {DUCKDB_VALUES}; \
         CREATE TABLE lake.nested (id INT, l VARIANT[], s STRUCT(v VARIANT, n INT)); \
         INSERT INTO lake.nested VALUES \
           (1, [1::VARIANT, NULL], {{'v': {{'k': 2}}::VARIANT, 'n': 1}}), (2, NULL, NULL);"
    )) else {
        return;
    };

    let ctx = DuckLakeSessionContext::new();
    run(
        &ctx,
        &format!(
            "ATTACH 'ducklake:duckdb:{}' AS lake (DATA_PATH '{}')",
            catalog.display(),
            data.display()
        ),
    )
    .await;
    let rows = run(&ctx, "SELECT id, to_json(v) FROM lake.main.t ORDER BY id").await;
    assert_eq!(rows, DUCKDB_VALUES_JSON);
    let rows = run(
        &ctx,
        "SELECT id, to_json(s['v']), s['n'], array_length(l) FROM lake.main.nested ORDER BY id",
    )
    .await;
    assert_eq!(rows, ["1|{\"k\":2}|1|2", "2|||"]);
    let rows = run(
        &ctx,
        "SELECT to_json(e) FROM (SELECT unnest(l) AS e FROM lake.main.nested) ORDER BY 1",
    )
    .await;
    assert_eq!(rows, ["1", ""]);
    run(&ctx, "CALL lake.set_option('data_inlining_row_limit', 100)").await;
    run(
        &ctx,
        "INSERT INTO lake.main.t VALUES (13, parse_json('{\"z\": [1, \"two\"]}')), (14, NULL)",
    )
    .await;
    let rows = run(
        &ctx,
        "SELECT id || '|' || coalesce(to_json(v), '') FROM lake.main.t WHERE id > 12 ORDER BY id",
    )
    .await;
    assert_eq!(rows, ["13|{\"z\":[1,\"two\"]}", "14|"]);
    drop(ctx);

    let rows = duckdb_script(&format!(
        "{cli_attach} SELECT count(*) FROM __ducklake_metadata_lake.ducklake_data_file; \
         SELECT id || '|' || coalesce(v::JSON::VARCHAR, '') FROM lake.t WHERE id > 12 ORDER BY id;"
    ))
    .unwrap();
    assert_eq!(rows, ["0", "13|{\"z\":[1,\"two\"]}", "14|"]);
}

/// DuckDB inlines variants inside lists and structs; the provider reads them.
#[tokio::test]
async fn reads_nested_variants_inlined_by_duckdb() {
    let dir = TempDir::new().unwrap();
    let Some(_) = duckdb_rows(
        &dir,
        "CALL lake.set_option('data_inlining_row_limit', 100); \
         CREATE TABLE lake.nested (id INT, l VARIANT[], s STRUCT(v VARIANT, n INT)); \
         INSERT INTO lake.nested VALUES \
           (1, [1::VARIANT, 'two'::VARIANT, NULL], {'v': {'k': [1, 2]}::VARIANT, 'n': 1}), \
           (2, NULL, NULL), \
           (3, [], {'v': NULL, 'n': 3});",
    ) else {
        return;
    };
    let ctx = DuckLakeSessionContext::new();
    run(&ctx, &attach_sql(&dir, "")).await;
    let rows = run(
        &ctx,
        "SELECT id, to_json(s['v']), s['n'] FROM lake.main.nested ORDER BY id",
    )
    .await;
    assert_eq!(rows, ["1|{\"k\":[1,2]}|1", "2||", "3||3"]);
    let rows = run(
        &ctx,
        "SELECT id, to_json(e) FROM (SELECT id, unnest(l) AS e FROM lake.main.nested) \
         ORDER BY id, to_json(e) NULLS LAST",
    )
    .await;
    assert_eq!(rows, ["1|\"two\"", "1|1", "1|"]);
}

/// A variant column added to a table reads as NULL in the older files.
#[tokio::test]
async fn adds_variant_columns() {
    let dir = TempDir::new().unwrap();
    let ctx = DuckLakeSessionContext::new();
    run(&ctx, &attach_sql(&dir, "")).await;
    run(&ctx, "CALL lake.set_option('data_inlining_row_limit', 0)").await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT)").await;
    run(&ctx, "INSERT INTO lake.main.t VALUES (1)").await;
    run(&ctx, "ALTER TABLE lake.main.t ADD COLUMN v VARIANT").await;
    run(
        &ctx,
        "INSERT INTO lake.main.t VALUES (2, parse_json('{\"a\": true}'))",
    )
    .await;
    let rows = run(
        &ctx,
        "SELECT id || '|' || coalesce(to_json(v), '') FROM lake.main.t ORDER BY id",
    )
    .await;
    assert_eq!(rows, ["1|", "2|{\"a\":true}"]);
    if let Some(rows) = duckdb_json(&dir, "t") {
        assert_eq!(rows, ["1|", "2|{\"a\":true}"]);
    }
}

/// A DuckLake 1.0 catalog in SQLite cannot inline a variant: the rows go to
/// a data file, which DuckDB reads.
#[tokio::test]
async fn v1_0_sqlite_catalogs_write_variants_to_files() {
    let dir = TempDir::new().unwrap();
    let ctx = DuckLakeSessionContext::new();
    run(&ctx, &attach_sql(&dir, ", DUCKLAKE_VERSION '1.0'")).await;
    run(&ctx, "CALL lake.set_option('data_inlining_row_limit', 100)").await;
    run(&ctx, "CREATE TABLE lake.main.t (id INT, v VARIANT)").await;
    run(&ctx, "CREATE TABLE lake.main.plain (id INT)").await;
    run(
        &ctx,
        "INSERT INTO lake.main.t VALUES (1, parse_json('[1, {\"b\": null}]'))",
    )
    .await;
    run(&ctx, "INSERT INTO lake.main.plain VALUES (1)").await;
    let files = catalog_rows(
        &dir,
        "SELECT t.table_name FROM ducklake_data_file f JOIN ducklake_table t USING (table_id) \
         ORDER BY 1",
    );
    assert_eq!(files, ["t"]);
    let rows = run(&ctx, "SELECT id || '|' || to_json(v) FROM lake.main.t").await;
    assert_eq!(rows, ["1|[1,{\"b\":null}]"]);
    if let Some(rows) = duckdb_json(&dir, "t") {
        assert_eq!(rows, ["1|[1,{\"b\":null}]"]);
    }
}
