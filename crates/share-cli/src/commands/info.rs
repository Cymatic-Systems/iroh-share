//! `iroh-share info`

use anyhow::Result;

use crate::cli::Cli;

pub fn run(cli: &Cli) -> Result<()> {
    let data_dir = cli.data_dir()?;
    println!("iroh-share {}", env!("CARGO_PKG_VERSION"));
    println!("data dir:   {}", data_dir.display());
    println!(
        "blobs ALPN: {}",
        String::from_utf8_lossy(iroh_share_node::BLOBS_ALPN)
    );
    Ok(())
}
