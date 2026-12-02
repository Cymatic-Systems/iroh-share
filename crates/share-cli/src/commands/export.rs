use std::path::Path;

use anyhow::{Context, Result, ensure};
use iroh_share_node::fetch::{export, target_path};
use iroh_share_node::store::{load_manifest, resolve};

use super::{fmt_bytes, with_store};
use crate::cli::ExportArgs;

pub async fn run(data_dir: &Path, args: ExportArgs) -> Result<()> {
    let (out, meta) = with_store(data_dir, |store| async move {
        let root = resolve(&store, &args.version).await?;
        let (_, meta) = load_manifest(&store, root).await?;
        let out = target_path(args.out.as_deref(), &meta)?;
        ensure!(
            args.force || !out.exists(),
            "{} already exists; pass --force to overwrite",
            out.display()
        );
        let meta = export(&store, root, &out)
            .await
            .with_context(|| format!("exporting to {}", out.display()))?;
        Ok((out, meta))
    })
    .await?;

    println!(
        "exported {} ({}) to {}",
        meta.name,
        fmt_bytes(meta.total_len),
        out.display()
    );
    Ok(())
}
