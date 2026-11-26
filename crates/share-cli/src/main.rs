mod cli;
mod logging;

use anyhow::Result;
use clap::Parser;

use crate::cli::{Cli, Command};

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    logging::init(cli.verbose, cli.quiet);

    match &cli.command {
        Command::Info => info(&cli),
    }
}

fn info(cli: &Cli) -> Result<()> {
    let data_dir = cli.data_dir()?;
    println!("iroh-share {}", env!("CARGO_PKG_VERSION"));
    println!("data dir:   {}", data_dir.display());
    println!(
        "blobs ALPN: {}",
        String::from_utf8_lossy(iroh_share_node::BLOBS_ALPN)
    );
    Ok(())
}
