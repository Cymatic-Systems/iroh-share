use std::path::Path;

use anyhow::{Context, Result};
use iroh_share_node::publish::import;

use super::{fmt_bytes, with_store};
use crate::cli::AddArgs;

pub async fn run(data_dir: &Path, args: AddArgs) -> Result<()> {
    let strategy = args.strategy()?;
    let tag = match &args.tag {
        Some(t) => t.clone(),
        None => args
            .file
            .file_name()
            .context("file has no name; pass --tag")?
            .to_string_lossy()
            .into_owned(),
    };
    let imported = with_store(data_dir, |store| async move {
        import(&store, &args.file, strategy, &tag)
            .await
            .with_context(|| format!("adding {}", args.file.display()))
    })
    .await?;

    let total = imported.meta.chunk_lens.len();
    println!(
        "added   {} ({}) as {:?}",
        imported.meta.name,
        fmt_bytes(imported.meta.total_len),
        imported.tag
    );
    println!("root    {}", imported.root);
    println!(
        "chunks  {total} total: {} new ({}), {} reused",
        imported.added_chunks,
        fmt_bytes(imported.added_bytes),
        imported.reused_chunks()
    );
    Ok(())
}
