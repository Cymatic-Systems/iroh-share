use std::path::Path;

use anyhow::{Context, Result};
use iroh_share_core::chunk::Strategy;
use iroh_share_node::Store;
use iroh_share_node::publish::{Imported, import};

use super::{Ctx, fmt_bytes, with_store};
use crate::cli::AddArgs;

pub async fn run(ctx: &Ctx, args: AddArgs) -> Result<()> {
    let strategy = args.strategy(&ctx.config)?;
    let imported = with_store(ctx, |store| async move {
        add(&store, &args.file, args.tag.as_deref(), strategy).await
    })
    .await?;
    report(&imported);
    Ok(())
}

/// Imports `file` under `tag`, or under its file name.
pub async fn add(
    store: &Store,
    file: &Path,
    tag: Option<&str>,
    strategy: Strategy,
) -> Result<Imported> {
    let tag = match tag {
        Some(t) => t.to_string(),
        None => file
            .file_name()
            .context("file has no name; pass --tag")?
            .to_string_lossy()
            .into_owned(),
    };
    import(store, file, strategy, &tag)
        .await
        .with_context(|| format!("adding {}", file.display()))
}

pub fn report(imported: &Imported) {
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
}
