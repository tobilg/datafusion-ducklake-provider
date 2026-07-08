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

    let mut options = HashMap::from([
        ("schema".to_string(), "main".to_string()),
        ("table".to_string(), table_name),
    ]);
    for (key, value) in object_store_options_from_env() {
        options.insert(format!("object_store_config.{key}"), value);
    }

    let ctx = SessionContext::new();
    let factory = DuckLakeTableFactory;
    let cmd = CreateExternalTable::builder(
        TableReference::bare("ducklake_s3_table"),
        catalog_path,
        "ducklake",
        Arc::new(DFSchema::empty()),
    )
    .with_options(options)
    .build();

    let table = factory.create(&ctx.state(), &cmd).await?;
    ctx.register_table("ducklake_s3_table", table)?;
    ctx.sql("SELECT * FROM ducklake_s3_table LIMIT 10")
        .await?
        .show()
        .await?;
    Ok(())
}

fn object_store_options_from_env() -> Vec<(String, String)> {
    vec![
        (
            "aws_endpoint".into(),
            env_or("DUCKLAKE_S3_ENDPOINT", "http://localhost:9000"),
        ),
        (
            "aws_access_key_id".into(),
            env_or("DUCKLAKE_S3_ACCESS_KEY_ID", "minioadmin"),
        ),
        (
            "aws_secret_access_key".into(),
            env_or("DUCKLAKE_S3_SECRET_ACCESS_KEY", "minioadmin"),
        ),
        (
            "aws_region".into(),
            env_or("DUCKLAKE_S3_REGION", "us-east-1"),
        ),
        ("aws_allow_http".into(), "true".into()),
        ("aws_virtual_hosted_style_request".into(), "false".into()),
    ]
}

fn env_or(key: &str, default: &str) -> String {
    env::var(key).unwrap_or_else(|_| default.to_string())
}

fn required_arg(index: usize, label: &str) -> Result<String, Box<dyn std::error::Error>> {
    env::args()
        .nth(index)
        .ok_or_else(|| format!("usage: s3_table_factory <{label}> [table]").into())
}
