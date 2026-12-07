use std::path::Path;
use std::time::SystemTime;

use anyhow::{Context, Result};
use iroh_share_node::Store;
use iroh_share_node::channel::Publisher;
use iroh_share_node::node::load_or_create_secret_key;

use super::{add, fmt_bytes, serve, with_store};
use crate::cli::PublishArgs;

pub async fn run(data_dir: &Path, args: PublishArgs) -> Result<()> {
    with_store(data_dir, |store| async move {
        let node = serve::start(data_dir, &store).await?;
        let key = load_or_create_secret_key(data_dir).context("loading the node key")?;
        let publisher = Publisher::new(&node, key, &args.channel).await?;
        println!("node    {}", node.endpoint().id());
        println!("channel {}", args.channel);
        println!("ticket  {}", publisher.ticket());
        if let Err(e) = publish(&store, &publisher, &args).await {
            node.shutdown().await?;
            return Err(e);
        }
        if !args.watch {
            return serve::serve_until_stopped(node).await;
        }

        eprintln!("watching {}", args.file.display());
        eprintln!("serving; press Ctrl-C to stop");
        let mut published = stamp(&args.file);
        let mut seen = published;
        let mut ticks = tokio::time::interval(args.poll);
        let shutdown = serve::shutdown_signal();
        tokio::pin!(shutdown);
        loop {
            tokio::select! {
                signal = &mut shutdown => {
                    eprintln!("stopping");
                    node.shutdown().await?;
                    return Ok(signal?);
                }
                _ = ticks.tick() => {
                    let now = stamp(&args.file);
                    // Publish once the file has stopped changing for one poll.
                    if now.is_some() && now == seen && now != published {
                        match publish(&store, &publisher, &args).await {
                            Ok(()) => published = now,
                            Err(e) => eprintln!("publish failed: {e:#}"),
                        }
                    }
                    seen = now;
                }
            }
        }
    })
    .await
}

async fn publish(store: &Store, publisher: &Publisher, args: &PublishArgs) -> Result<()> {
    let imported = add::add(store, &args.add_args()).await?;
    match publisher.publish(&imported).await? {
        Some(a) => println!(
            "published #{} {} ({}) root {}: {} new chunks ({}), {} reused",
            a.seq(),
            a.announcement.name,
            fmt_bytes(a.announcement.total_len),
            a.root(),
            imported.added_chunks,
            fmt_bytes(imported.added_bytes),
            imported.reused_chunks()
        ),
        None => {
            let latest = publisher
                .latest()
                .expect("unchanged means there is a latest");
            println!("unchanged: already published as #{}", latest.seq());
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Stamp {
    len: u64,
    modified: Option<SystemTime>,
    inode: u64,
}

fn stamp(path: &Path) -> Option<Stamp> {
    let meta = std::fs::metadata(path).ok()?;
    #[cfg(unix)]
    let inode = std::os::unix::fs::MetadataExt::ino(&meta);
    #[cfg(not(unix))]
    let inode = 0;
    Some(Stamp {
        len: meta.len(),
        modified: meta.modified().ok(),
        inode,
    })
}
