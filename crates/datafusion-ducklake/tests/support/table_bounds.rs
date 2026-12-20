//! Table-level bounds that DuckDB writes as NULL: a bound that contains a
//! NUL byte, and the bounds a later append leaves unknown because of it.
//! Each case runs the same statements through DuckDB and through this
//! provider, and the two catalogs must record the same table stats.

use std::path::Path;
use std::process::Command;

use datafusion_ducklake_provider::datafusion::prelude::SessionContext;
use tempfile::TempDir;

use super::nested_schema::run;

/// One table and its appends, each its own commit. `{struct_type}` stands
/// for `STRUCT(a VARCHAR, b INT)`, `{a0b}` for `'a' || chr(0) || 'b'`, `{z0}` for `'z' || chr(0)`, and
/// `{struct_null_a}` / `{struct_x}` for structs `{'a': NULL, 'b': 1}` and
/// `{'a': 'x', 'b': 2}`.
struct Case {
    table: &'static str,
    column_type: &'static str,
    appends: &'static [&'static str],
}

const CASES: &[Case] = &[
    // The bounds of the first append contain NUL bytes: DuckDB writes NULL
    // and keeps them unknown, though the next append has plain values.
    Case {
        table: "nul_only",
        column_type: "VARCHAR",
        appends: &["({a0b})", "('c')"],
    },
    Case {
        table: "nul_and_null",
        column_type: "VARCHAR",
        appends: &["({a0b}), (NULL)", "('c')"],
    },
    // Only the max has a NUL byte: the min keeps merging.
    Case {
        table: "max_only",
        column_type: "VARCHAR",
        appends: &["('a'), ({z0}), (NULL)", "('zz'), ('0')"],
    },
    // All values NULL so far: the next append's bounds are the table's.
    Case {
        table: "all_null",
        column_type: "VARCHAR",
        appends: &["(NULL), (NULL)", "('c')"],
    },
    // A struct field with only NULL values in its first rows.
    Case {
        table: "struct_field",
        column_type: "{struct_type}",
        appends: &["({struct_null_a})", "({struct_x})"],
    },
];

const DUCKDB_VALUES: &[(&str, &str)] = &[
    ("{struct_type}", "STRUCT(a VARCHAR, b INT)"),
    ("{a0b}", "'a' || chr(0) || 'b'"),
    ("{z0}", "'z' || chr(0)"),
    ("{struct_null_a}", "{'a': NULL, 'b': 1}"),
    ("{struct_x}", "{'a': 'x', 'b': 2}"),
];

const DATAFUSION_VALUES: &[(&str, &str)] = &[
    ("{struct_type}", "STRUCT<a VARCHAR, b INT>"),
    ("{a0b}", "CAST(X'610062' AS VARCHAR)"),
    ("{z0}", "CAST(X'7A00' AS VARCHAR)"),
    (
        "{struct_null_a}",
        "named_struct('a', CAST(NULL AS VARCHAR), 'b', CAST(1 AS INT))",
    ),
    (
        "{struct_x}",
        "named_struct('a', CAST('x' AS VARCHAR), 'b', CAST(2 AS INT))",
    ),
];

fn spell(sql: &str, values: &[(&str, &str)]) -> String {
    values
        .iter()
        .fold(sql.to_string(), |sql, (placeholder, value)| {
            sql.replace(placeholder, value)
        })
}

fn statements(values: &[(&str, &str)]) -> Vec<String> {
    let mut statements = CASES
        .iter()
        .map(|case| {
            format!(
                "CREATE TABLE lake.main.{} (v {})",
                case.table,
                spell(case.column_type, values)
            )
        })
        .collect::<Vec<_>>();
    for case in CASES {
        statements.extend(case.appends.iter().map(|rows| {
            format!(
                "INSERT INTO lake.main.{} VALUES {}",
                case.table,
                spell(rows, values)
            )
        }));
    }
    statements
}

fn attach_options(dir: &Path, inlining_limit: usize) -> String {
    format!(
        "(DATA_PATH '{}', DATA_INLINING_ROW_LIMIT {inlining_limit})",
        dir.join("data").display()
    )
}

/// Runs the cases in DuckDB, or returns `false` when its CLI or extensions
/// are not available.
fn duckdb_lake(dir: &Path, version: &str, inlining_limit: usize) -> bool {
    let mut script = format!(
        "SET ducklake_default_version = '{version}'; \
         ATTACH 'ducklake:sqlite:{}' AS lake {};",
        dir.join("catalog.ducklake").display(),
        attach_options(dir, inlining_limit)
    );
    for statement in statements(DUCKDB_VALUES) {
        script.push_str(&statement);
        script.push(';');
    }
    let Ok(output) = Command::new("duckdb")
        .args(["-no-init", "-batch", "-c", &script])
        .output()
    else {
        eprintln!("skipping DuckDB table bounds cross-check: no duckdb CLI");
        return false;
    };
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr).to_string();
        if stderr.contains("Failed to load") || stderr.contains("not found") {
            eprintln!("skipping DuckDB table bounds cross-check: {stderr}");
            return false;
        }
        panic!("duckdb failed: {stderr}");
    }
    true
}

async fn datafusion_lake(dir: &Path, version: &str, inlining_limit: usize) {
    let ctx = SessionContext::new();
    run(
        &ctx,
        &format!(
            "ATTACH 'ducklake:sqlite:{}' AS lake {}",
            dir.join("catalog.ducklake").display(),
            attach_options(dir, inlining_limit)
                .replace(')', &format!(", DUCKLAKE_VERSION '{version}')"))
        ),
    )
    .await;
    for statement in statements(DATAFUSION_VALUES) {
        run(&ctx, &statement).await;
    }
}

/// The table stats rows of a catalog, bounds in hex so NUL bytes show.
fn table_stats(dir: &Path, version: &str) -> Vec<String> {
    let exactness = if version == "1.0" {
        "'-:-'"
    } else {
        "COALESCE(CAST(s.min_is_exact AS TEXT), 'NULL') || ':' || \
         COALESCE(CAST(s.max_is_exact AS TEXT), 'NULL')"
    };
    let conn = rusqlite::Connection::open(dir.join("catalog.ducklake")).unwrap();
    let mut stmt = conn
        .prepare(&format!(
            "SELECT t.table_name || ':' || s.column_id || ':' || \
                    COALESCE(CAST(s.contains_null AS TEXT), 'NULL') || ':' || \
                    CASE WHEN s.min_value IS NULL THEN 'NULL' ELSE hex(s.min_value) END || ':' || \
                    CASE WHEN s.max_value IS NULL THEN 'NULL' ELSE hex(s.max_value) END || ':' || {} \
             FROM ducklake_table_column_stats s \
             JOIN ducklake_table t ON t.table_id = s.table_id AND t.end_snapshot IS NULL \
             ORDER BY 1",
            exactness
        ))
        .unwrap();
    stmt.query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap()
}

#[tokio::test]
async fn table_bounds_with_nul_bytes_match_duckdb() {
    for version in ["1.0", "1.1"] {
        // Limit 0 writes every append to a data file, limit 10 inlines them.
        for inlining_limit in [0, 10] {
            let duckdb = TempDir::new().unwrap();
            if !duckdb_lake(duckdb.path(), version, inlining_limit) {
                return;
            }
            let datafusion = TempDir::new().unwrap();
            datafusion_lake(datafusion.path(), version, inlining_limit).await;
            assert_eq!(
                table_stats(datafusion.path(), version),
                table_stats(duckdb.path(), version),
                "table stats at version {version}, inlining limit {inlining_limit}"
            );
        }
    }
}
