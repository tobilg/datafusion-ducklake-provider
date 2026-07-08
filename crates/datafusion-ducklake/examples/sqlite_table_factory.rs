use std::collections::HashMap;
use std::env;
use std::sync::Arc;

use datafusion_ducklake_provider::DuckLakeTableFactory;
use datafusion_ducklake_provider::datafusion::catalog::TableProviderFactory;
use datafusion_ducklake_provider::datafusion::common::{DFSchema, TableReference};
use datafusion_ducklake_provider::datafusion::logical_expr::CreateExternalTable;
use datafusion_ducklake_provider::datafusion::prelude::SessionContext;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let catalog_path = required_arg(1, "catalog.sqlite")?;
    let table_name = env::args().nth(2).unwrap_or_else(|| "numbers".to_string());

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare("ducklake_table"),
        catalog_path,
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(HashMap::from([
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), table_name),
    ]))
    .build();

    let table = factory.create(&ctx.state(), &cmd).await?;
    ctx.register_table("ducklake_table", table)?;
    ctx.sql("SELECT * FROM ducklake_table LIMIT 10")
        .await?
        .show()
        .await?;
    Ok(())
}

fn required_arg(index: usize, label: &str) -> Result<String, Box<dyn std::error::Error>> {
    env::args()
        .nth(index)
        .ok_or_else(|| format!("usage: sqlite_table_factory <{label}> [table]").into())
}
