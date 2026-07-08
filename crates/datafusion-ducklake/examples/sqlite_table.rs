use std::env;
use std::sync::Arc;

use datafusion_ducklake_provider::DuckLakeTable;
use datafusion_ducklake_provider::datafusion::prelude::SessionContext;
use ducklake_storage::sqlite::SqliteCatalog;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let catalog_path = required_arg(1, "catalog.sqlite")?;
    let table_name = env::args().nth(2).unwrap_or_else(|| "numbers".to_string());

    let ctx = SessionContext::new();
    let backend = Arc::new(SqliteCatalog::new(catalog_path));
    let table = DuckLakeTable::try_new(backend, "main", table_name, None).await?;
    ctx.register_table("ducklake_table", Arc::new(table))?;

    ctx.sql("SELECT * FROM ducklake_table LIMIT 10")
        .await?
        .show()
        .await?;
    Ok(())
}

fn required_arg(index: usize, label: &str) -> Result<String, Box<dyn std::error::Error>> {
    env::args()
        .nth(index)
        .ok_or_else(|| format!("usage: sqlite_table <{label}> [table]").into())
}
