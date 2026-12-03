use std::path::Path;

use anyhow::{Context, Result, ensure};
use iroh_share_node::fetch::{export, fetch, target_path};
use iroh_share_node::node::{bind_endpoint, load_or_create_secret_key};

use super::{fmt_bytes, with_store};
use crate::cli::FetchArgs;

pub async fn run(data_dir: &Path, args: FetchArgs) -> Result<()> {
    // Fail before downloading when the output is already known to clash.
    if let Some(out) = args.out.as_deref().filter(|p| !p.is_dir()) {
        ensure!(
            args.force || !out.exists(),
            "{} already exists; pass --force to overwrite",
            out.display()
        );
    }
    let key = load_or_create_secret_key(data_dir).context("loading the node key")?;
    let (fetched, out) = with_store(data_dir, |store| async move {
        let endpoint = bind_endpoint(key).await?;
        let result = fetch(&store, &endpoint, &args.ticket, args.tag.as_deref()).await;
        endpoint.close().await;
        let fetched = result.context("fetching")?;

        let out = target_path(args.out.as_deref(), &fetched.meta)?;
        ensure!(
            args.force || !out.exists(),
            "{} already exists; the version is stored as {:?}, so pass --force or use `export`",
            out.display(),
            fetched.tag
        );
        export(&store, fetched.root, &out)
            .await
            .with_context(|| format!("exporting to {}", out.display()))?;
        Ok((fetched, out))
    })
    .await?;

    println!(
        "fetched {} ({}) as {:?}",
        fetched.meta.name,
        fmt_bytes(fetched.meta.total_len),
        fetched.tag
    );
    println!("root    {}", fetched.root);
    println!(
        "chunks  {} total: {} fetched ({}), {} reused ({})",
        fetched.meta.chunk_lens.len(),
        fetched.fetched_chunks,
        fmt_bytes(fetched.fetched_bytes),
        fetched.reused_chunks,
        fmt_bytes(fetched.reused_bytes)
    );
    println!("network {} received", fmt_bytes(fetched.received_bytes));
    println!("wrote   {}", out.display());
    Ok(())
}
