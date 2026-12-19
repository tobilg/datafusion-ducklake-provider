//! Upstream DuckLake `variant` tests, checked against DuckDB.
//!
//! DuckDB replays an upstream test file into a SQLite catalog. For every table
//! with a top-level variant column:
//!
//! - the provider reads the values DuckDB reads;
//! - a copy the provider writes with `CREATE TABLE AS` carries the shredded
//!   file and table stats of a copy DuckDB writes of the same table;
//! - DuckDB reads the provider's copy as it reads the original.

use std::fs;
use std::sync::Arc;

use datafusion_ducklake_provider::datafusion::arrow::array::{Array, StringArray};
use datafusion_ducklake_provider::datafusion::arrow::compute::cast;
use datafusion_ducklake_provider::datafusion::arrow::datatypes::{DataType, Field};
use datafusion_ducklake_provider::datafusion::prelude::SessionContext;
use datafusion_ducklake_provider::{
    ducklake_sql, register_ducklake_catalog, register_ducklake_variant_support,
};
use ducklake_storage::sqlite::SqliteCatalog;
use serde_json::Value;

use super::{
    UpstreamSqllogicFixture, duckdb_copy_to_tsv_sql, duckdb_ducklake_extension_available,
    escape_sql_path, normalize_upstream_sqllogictest_syntax, parse_duckdb_tsv_rows,
    parse_sqllogic_blocks, replay_prefix_before, run_duckdb_script, workspace_path,
};

const VARIANT_EXTENSION: &str = "arrow.parquet.variant";
const DATAFUSION_COPY: &str = "__datafusion_copy";
const DUCKDB_COPY: &str = "__duckdb_copy";

/// A table with top-level variant columns, and no variants nested deeper.
#[derive(Debug)]
struct VariantTable {
    schema: String,
    name: String,
    columns: Vec<String>,
}

impl VariantTable {
    fn reference(&self, suffix: &str) -> String {
        format!(
            "lake.{}.{}",
            quote_ident(&self.schema),
            quote_ident(&format!("{}{suffix}", self.name))
        )
    }

    fn duckdb_json_query(&self, suffix: &str) -> String {
        let columns = self
            .columns
            .iter()
            .map(|column| {
                // `to_json` writes a binary value in base64.
                let column = quote_ident(column);
                format!(
                    "CASE WHEN variant_typeof({column}) = 'BLOB' \
                     THEN to_json(base64(CAST({column} AS BLOB))) \
                     ELSE CAST({column} AS JSON) END"
                )
            })
            .collect::<Vec<_>>()
            .join(", ");
        format!("SELECT {columns} FROM {}", self.reference(suffix))
    }

    fn datafusion_json_query(&self) -> String {
        let columns = self
            .columns
            .iter()
            .map(|column| format!("to_json({})", quote_ident(column)))
            .collect::<Vec<_>>()
            .join(", ");
        format!("SELECT {columns} FROM {}", self.reference(""))
    }
}

/// Replays `relative_path` in DuckDB and checks each of its variant tables,
/// whose number must be `expected_tables`.
pub(super) async fn assert_upstream_variant_oracle(relative_path: &str, expected_tables: usize) {
    let path = workspace_path(relative_path);
    let source = match fs::read_to_string(&path) {
        Ok(source) => normalize_upstream_sqllogictest_syntax(&source),
        Err(err) => {
            eprintln!(
                "skipping upstream DuckLake variant oracle: {} is unavailable ({err})",
                path.display()
            );
            return;
        }
    };
    if !duckdb_ducklake_extension_available() {
        eprintln!(
            "skipping upstream DuckLake variant oracle: duckdb CLI or ducklake extension is unavailable"
        );
        return;
    }
    // A bare file path attaches a DuckDB catalog; the oracle reads SQLite.
    let source = source.replace("'ducklake:{TEST_DIR}/", "'ducklake:sqlite:{TEST_DIR}/");
    let blocks = parse_sqllogic_blocks(&source);
    let prefix = replay_prefix_before(&blocks, blocks.len());
    let fixture = UpstreamSqllogicFixture::try_new(&prefix)
        .unwrap_or_else(|err| panic!("failed to replay {relative_path} in DuckDB: {err}"));
    let catalog = fixture.catalog_path.clone();
    let work = fixture._tmp.path().join("variant_oracle");
    fs::create_dir_all(&work).unwrap();

    let tables = variant_tables(&catalog).await;
    assert_eq!(
        tables.len(),
        expected_tables,
        "variant tables of {relative_path}: {tables:?}"
    );

    // DuckDB reads each table and writes its copy to a data file.
    let mut script = attach_script(&catalog);
    script.push_str("CALL lake.set_option('data_inlining_row_limit', 0);\n");
    for (index, table) in tables.iter().enumerate() {
        script.push_str(&format!(
            "CREATE TABLE {} AS SELECT * FROM {};\n",
            table.reference(DUCKDB_COPY),
            table.reference("")
        ));
        script.push_str(&copy_to(
            &table.duckdb_json_query(""),
            &work.join(format!("original_{index}.tsv")),
        ));
    }
    run_duckdb_script(&script)
        .unwrap_or_else(|err| panic!("DuckDB copies of {relative_path}: {err}"));

    // The provider reads each table and writes its own copy.
    let mut ctx = SessionContext::new();
    register_ducklake_variant_support(&mut ctx).unwrap();
    register_ducklake_catalog(&ctx, "lake", Arc::new(SqliteCatalog::new(&catalog)))
        .await
        .unwrap();
    for (index, table) in tables.iter().enumerate() {
        let duckdb = read_tsv(&work.join(format!("original_{index}.tsv")));
        let datafusion = datafusion_rows(&ctx, &table.datafusion_json_query()).await;
        assert_eq!(
            normalized_json_rows(&datafusion),
            normalized_json_rows(&duckdb),
            "{relative_path}: provider read of {} differs from DuckDB",
            table.reference("")
        );
        ducklake_sql(
            &ctx,
            &format!(
                "CREATE TABLE {} AS SELECT * FROM {}",
                table.reference(DATAFUSION_COPY),
                table.reference("")
            ),
        )
        .await
        .unwrap_or_else(|err| panic!("{relative_path}: provider copy of {}: {err}", table.name))
        .collect()
        .await
        .unwrap_or_else(|err| panic!("{relative_path}: provider copy of {}: {err}", table.name));
    }
    drop(ctx);

    // DuckDB reads the provider's copies, and lists the stats of both copies.
    let mut script = attach_script(&catalog);
    for (index, table) in tables.iter().enumerate() {
        script.push_str(&copy_to(
            &table.duckdb_json_query(DATAFUSION_COPY),
            &work.join(format!("datafusion_copy_{index}.tsv")),
        ));
        for suffix in [DATAFUSION_COPY, DUCKDB_COPY] {
            let name = escape_literal(&format!("{}{suffix}", table.name));
            script.push_str(&copy_to(
                &variant_stats_query(&name),
                &work.join(format!("variant_stats{suffix}_{index}.tsv")),
            ));
            script.push_str(&copy_to(
                &column_stats_query(&name),
                &work.join(format!("column_stats{suffix}_{index}.tsv")),
            ));
            script.push_str(&copy_to(
                &table_stats_query(&name),
                &work.join(format!("table_stats{suffix}_{index}.tsv")),
            ));
        }
    }
    run_duckdb_script(&script)
        .unwrap_or_else(|err| panic!("DuckDB reads of {relative_path} copies: {err}"));

    for (index, table) in tables.iter().enumerate() {
        let original = read_tsv(&work.join(format!("original_{index}.tsv")));
        let copy = read_tsv(&work.join(format!("datafusion_copy_{index}.tsv")));
        assert_eq!(
            sorted(copy),
            sorted(original),
            "{relative_path}: DuckDB read of the provider copy of {} differs",
            table.name
        );
        let read =
            |kind: &str, suffix: &str| read_tsv(&work.join(format!("{kind}{suffix}_{index}.tsv")));
        assert_eq!(
            read("variant_stats", DATAFUSION_COPY),
            read("variant_stats", DUCKDB_COPY),
            "{relative_path}: ducklake_file_variant_stats of the copies of {}",
            table.name
        );
        assert_eq!(
            comparable_column_stats(read("column_stats", DATAFUSION_COPY)),
            comparable_column_stats(read("column_stats", DUCKDB_COPY)),
            "{relative_path}: variant extra_stats of the copies of {}",
            table.name
        );
        assert_eq!(
            comparable_column_stats(read("table_stats", DATAFUSION_COPY)),
            comparable_column_stats(read("table_stats", DUCKDB_COPY)),
            "{relative_path}: table stats of the copies of {}",
            table.name
        );
    }
}

async fn variant_tables(catalog: &std::path::Path) -> Vec<VariantTable> {
    let ctx = SessionContext::new();
    let provider = register_ducklake_catalog(&ctx, "lake", Arc::new(SqliteCatalog::new(catalog)))
        .await
        .unwrap();
    drop(provider);
    let lake = ctx.catalog("lake").unwrap();
    let mut tables = Vec::new();
    let mut schemas = lake.schema_names();
    schemas.sort();
    for schema_name in schemas {
        let schema = lake.schema(&schema_name).unwrap();
        let mut names = schema.table_names();
        names.sort();
        for name in names {
            let Some(table) = schema.table(&name).await.unwrap() else {
                continue;
            };
            let fields = table.schema().fields().clone();
            if fields
                .iter()
                .any(|field| !is_variant(field) && nests_variant(field.data_type()))
            {
                continue;
            }
            let columns = fields
                .iter()
                .filter(|field| is_variant(field))
                .map(|field| field.name().clone())
                .collect::<Vec<_>>();
            if !columns.is_empty() {
                tables.push(VariantTable {
                    schema: schema_name.clone(),
                    name,
                    columns,
                });
            }
        }
    }
    tables
}

fn is_variant(field: &Field) -> bool {
    field
        .metadata()
        .get("ARROW:extension:name")
        .is_some_and(|name| name == VARIANT_EXTENSION)
}

fn nests_variant(data_type: &DataType) -> bool {
    match data_type {
        DataType::Struct(fields) => fields
            .iter()
            .any(|field| is_variant(field) || nests_variant(field.data_type())),
        DataType::List(field)
        | DataType::LargeList(field)
        | DataType::ListView(field)
        | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) => is_variant(field) || nests_variant(field.data_type()),
        _ => false,
    }
}

async fn datafusion_rows(ctx: &SessionContext, sql: &str) -> Vec<Vec<String>> {
    let batches = ctx
        .sql(sql)
        .await
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
        .collect()
        .await
        .unwrap_or_else(|err| panic!("{sql}: {err}"));
    let mut rows = Vec::new();
    for batch in &batches {
        let columns = batch
            .columns()
            .iter()
            .map(|column| cast(column, &DataType::Utf8).unwrap())
            .collect::<Vec<_>>();
        for row in 0..batch.num_rows() {
            rows.push(
                columns
                    .iter()
                    .map(|column| {
                        let strings = column.as_any().downcast_ref::<StringArray>().unwrap();
                        if strings.is_null(row) {
                            "NULL".to_string()
                        } else {
                            strings.value(row).to_string()
                        }
                    })
                    .collect(),
            );
        }
    }
    rows
}

/// Rows of JSON values, parsed so that formatting does not matter, and
/// sorted: neither side orders its rows.
fn normalized_json_rows(rows: &[Vec<String>]) -> Vec<Vec<String>> {
    sorted(
        rows.iter()
            .map(|row| {
                row.iter()
                    .map(|value| match serde_json::from_str::<Value>(value) {
                        Ok(json) => json.to_string(),
                        Err(_) => value.clone(),
                    })
                    .collect()
            })
            .collect(),
    )
}

fn sorted(mut rows: Vec<Vec<String>>) -> Vec<Vec<String>> {
    rows.sort();
    rows
}

/// Stats rows whose `extra_stats` lists the paths in a fixed order and
/// without their `column_size_bytes`: the two writers order the table-level
/// paths differently and encode the column differently.
fn comparable_column_stats(rows: Vec<Vec<String>>) -> Vec<Vec<String>> {
    rows.into_iter()
        .map(|row| {
            row.into_iter()
                .map(|value| match serde_json::from_str::<Value>(&value) {
                    Ok(Value::Array(paths)) => {
                        let mut paths = paths
                            .into_iter()
                            .map(|mut path| {
                                if let Value::Object(stats) = &mut path {
                                    stats.remove("column_size_bytes");
                                }
                                path.to_string()
                            })
                            .collect::<Vec<_>>();
                        paths.sort();
                        format!("[{}]", paths.join(","))
                    }
                    _ => value,
                })
                .collect()
        })
        .collect()
}

fn variant_stats_query(table_name: &str) -> String {
    format!(
        "SELECT c.column_name, s.variant_path, s.shredded_type, s.min_value, s.max_value, \
                s.null_count, s.value_count, s.contains_nan \
         FROM __ducklake_metadata_lake.ducklake_file_variant_stats s \
         JOIN __ducklake_metadata_lake.ducklake_table t \
           ON t.table_id = s.table_id AND t.end_snapshot IS NULL \
         JOIN __ducklake_metadata_lake.ducklake_column c \
           ON c.table_id = s.table_id AND c.column_id = s.column_id AND c.end_snapshot IS NULL \
         WHERE t.table_name = '{table_name}' \
         ORDER BY ALL"
    )
}

fn column_stats_query(table_name: &str) -> String {
    format!(
        "SELECT c.column_name, s.extra_stats \
         FROM __ducklake_metadata_lake.ducklake_file_column_stats s \
         JOIN __ducklake_metadata_lake.ducklake_table t \
           ON t.table_id = s.table_id AND t.end_snapshot IS NULL \
         JOIN __ducklake_metadata_lake.ducklake_column c \
           ON c.table_id = s.table_id AND c.column_id = s.column_id AND c.end_snapshot IS NULL \
         WHERE t.table_name = '{table_name}' AND c.parent_column IS NULL \
         ORDER BY ALL"
    )
}

fn table_stats_query(table_name: &str) -> String {
    format!(
        "SELECT c.column_name, s.contains_null, s.contains_nan, s.min_value, s.max_value, \
                s.extra_stats \
         FROM __ducklake_metadata_lake.ducklake_table_column_stats s \
         JOIN __ducklake_metadata_lake.ducklake_table t \
           ON t.table_id = s.table_id AND t.end_snapshot IS NULL \
         JOIN __ducklake_metadata_lake.ducklake_column c \
           ON c.table_id = s.table_id AND c.column_id = s.column_id AND c.end_snapshot IS NULL \
         WHERE t.table_name = '{table_name}' AND c.parent_column IS NULL \
           AND c.column_type = 'variant' \
         ORDER BY ALL"
    )
}

fn attach_script(catalog: &std::path::Path) -> String {
    format!(
        "INSTALL ducklake; LOAD ducklake; SET timezone = 'UTC';\n\
         ATTACH 'ducklake:sqlite:{}' AS lake;\n",
        escape_sql_path(catalog)
    )
}

fn copy_to(query: &str, path: &std::path::Path) -> String {
    format!(
        "{};\n",
        duckdb_copy_to_tsv_sql(query, &escape_sql_path(path))
    )
}

fn read_tsv(path: &std::path::Path) -> Vec<Vec<String>> {
    let output = fs::read_to_string(path)
        .unwrap_or_else(|err| panic!("read DuckDB output {}: {err}", path.display()));
    parse_duckdb_tsv_rows(&output)
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn escape_literal(value: &str) -> String {
    value.replace('\'', "''")
}
