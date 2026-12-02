use std::path::Path;

use anyhow::Result;
use iroh_share_node::store::list_versions;

use super::{fmt_bytes, with_store};

pub async fn run(data_dir: &Path) -> Result<()> {
    let versions = with_store(
        data_dir,
        |store| async move { Ok(list_versions(&store).await?) },
    )
    .await?;
    if versions.is_empty() {
        println!("no versions stored");
        return Ok(());
    }
    println!(
        "{:<24} {:<24} {:>12} {:>8}  root",
        "tag", "file", "size", "chunks"
    );
    for v in versions {
        println!(
            "{:<24} {:<24} {:>12} {:>8}  {}",
            v.tag,
            v.meta.name,
            fmt_bytes(v.meta.total_len),
            v.meta.chunk_lens.len(),
            v.root
        );
    }
    Ok(())
}
