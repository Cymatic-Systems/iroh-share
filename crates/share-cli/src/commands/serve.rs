use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use iroh_share_node::Store;
use iroh_share_node::channel::Channels;
use iroh_share_node::node::{Node, Relay, bind_endpoint, load_or_create_secret_key};
use iroh_share_node::store::list_versions;

use super::{Ctx, add, with_store};
use crate::cli::AddArgs;

const ONLINE_TIMEOUT: Duration = Duration::from_secs(10);

/// `share`: add a file, print its ticket and serve until stopped.
pub async fn share(ctx: &Ctx, args: AddArgs) -> Result<()> {
    let strategy = args.strategy(&ctx.config)?;
    with_store(ctx, |store| async move {
        let imported = add::add(&store, &args.file, args.tag.as_deref(), strategy).await?;
        add::report(&imported);
        let node = start(ctx, &store).await?;
        println!("ticket  {}", node.ticket(imported.root));
        serve_until_stopped(node).await
    })
    .await
}

/// `serve`: provide everything in the store, printing a ticket per stored version.
pub async fn serve(ctx: &Ctx) -> Result<()> {
    with_store(ctx, |store| async move {
        let versions = list_versions(&store).await?;
        let node = start(ctx, &store).await?;
        println!("node    {}", node.endpoint().id());
        if versions.is_empty() {
            println!("no versions stored");
        }
        for v in versions {
            println!("{} ({})  {}", v.tag, v.meta.name, node.ticket(v.root));
        }
        for channel in node.channels().names() {
            if let Some(latest) = node.channels().latest(&channel) {
                println!(
                    "channel {channel} #{} ({})",
                    latest.seq(),
                    latest.announcement.name
                );
            }
        }
        serve_until_stopped(node).await
    })
    .await
}

/// Starts a node with the relay and allowlist settings from the config, and waits until its
/// tickets can carry an address.
pub(super) async fn start(ctx: &Ctx, store: &Store) -> Result<Node> {
    let key = load_or_create_secret_key(&ctx.data_dir).context("loading the node key")?;
    let channels = Channels::open(&ctx.data_dir).context("opening channel logs")?;
    let relay = ctx.config.relay();
    let endpoint = bind_endpoint(key, relay).await?;
    let node = Node::spawn_with(endpoint, store, channels, ctx.config.node_options()?);
    match relay {
        Relay::Default => {
            if !node.wait_online(ONLINE_TIMEOUT).await {
                tracing::warn!("no relay connection yet; tickets only carry direct addresses");
            }
        }
        Relay::Disabled => {
            let started = Instant::now();
            while node.endpoint().addr().ip_addrs().next().is_none() {
                if started.elapsed() > ONLINE_TIMEOUT {
                    tracing::warn!("no direct address yet; tickets carry only the node ID");
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
    Ok(node)
}

pub(super) async fn serve_until_stopped(node: Node) -> Result<()> {
    eprintln!("serving; press Ctrl-C to stop");
    let signal = shutdown_signal().await;
    eprintln!("stopping");
    node.shutdown().await?;
    Ok(signal?)
}

/// Ctrl-C, or SIGTERM from a service manager or `docker stop`.
pub(super) async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate())?;
        tokio::select! {
            r = tokio::signal::ctrl_c() => r,
            _ = term.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}
