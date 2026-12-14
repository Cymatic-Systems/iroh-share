use std::path::Path;

use anyhow::{Context, Result};
use iroh_share_node::node::load_or_create_secret_key;

use crate::config::{Config, FILE_NAME};

/// Prints versions and paths, whether the config loads, and the node ID other nodes put in
/// their allowlists. Creates the node key if there is none yet.
pub fn run(data_dir: &Path, config: Option<&Path>) -> Result<()> {
    println!("iroh-share {}", env!("CARGO_PKG_VERSION"));
    println!("data dir:   {}", data_dir.display());
    let path = config.map_or_else(|| data_dir.join(FILE_NAME), Path::to_path_buf);
    let status = match Config::load(data_dir, config) {
        Ok(_) if !path.exists() => "not found, using defaults".to_string(),
        Ok(_) => "ok".to_string(),
        Err(e) => format!("invalid: {e:#}"),
    };
    println!("config:     {} ({status})", path.display());
    println!(
        "blobs ALPN: {}",
        String::from_utf8_lossy(iroh_share_node::BLOBS_ALPN)
    );
    let key = load_or_create_secret_key(data_dir).context("loading the node key")?;
    println!("node id:    {}", key.public());
    Ok(())
}
