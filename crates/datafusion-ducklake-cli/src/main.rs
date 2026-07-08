use clap::Parser;
use datafusion_ducklake_cli::Cli;

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    if let Err(err) = datafusion_ducklake_cli::run(cli).await {
        eprintln!("ducklake-cli: {err}");
        std::process::exit(err.exit_code());
    }
}
