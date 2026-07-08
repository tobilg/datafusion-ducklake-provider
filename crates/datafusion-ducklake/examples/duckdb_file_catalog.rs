use std::env;

use datafusion_ducklake_provider::DuckLakeSessionContext;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let catalog_path = required_arg(1, "catalog.duckdb")?;
    let table_name = env::args().nth(2).unwrap_or_else(|| "numbers".to_string());

    let ctx = DuckLakeSessionContext::new();
    let location = sql_string_literal(&format!("ducklake:duckdb:{catalog_path}"));
    ctx.sql(&format!("ATTACH {location} AS lake")).await?;

    ctx.sql(&format!("SELECT * FROM lake.main.{table_name} LIMIT 10"))
        .await?
        .show()
        .await?;
    Ok(())
}

fn required_arg(index: usize, label: &str) -> Result<String, Box<dyn std::error::Error>> {
    env::args()
        .nth(index)
        .ok_or_else(|| format!("usage: duckdb_file_catalog <{label}> [table]").into())
}

fn sql_string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
