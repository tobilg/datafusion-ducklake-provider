use std::env;

use datafusion_ducklake_provider::DuckLakeSessionContext;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let uri = env::args()
        .nth(1)
        .unwrap_or_else(|| "quack:localhost".to_string());
    let token = env::args().nth(2).unwrap_or_else(|| "asdf".to_string());
    let table_name = env::args().nth(3).unwrap_or_else(|| "numbers".to_string());

    let mut options = vec![format!("TOKEN {}", sql_string_literal(&token))];
    if let Ok(metadata_catalog) = env::var("DUCKLAKE_QUACK_METADATA_CATALOG") {
        options.push(format!(
            "METADATA_CATALOG {}",
            sql_string_literal(&metadata_catalog)
        ));
    }

    let ctx = DuckLakeSessionContext::new();
    let location = sql_string_literal(&format!("ducklake:quack:{uri}"));
    ctx.sql(&format!(
        "ATTACH {location} AS lake ({})",
        options.join(", ")
    ))
    .await?;

    ctx.sql(&format!("SELECT * FROM lake.main.{table_name} LIMIT 10"))
        .await?
        .show()
        .await?;
    Ok(())
}

fn sql_string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
