use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use iroh_share_node::Store;
use iroh_share_node::channel::{Announced, SubscribeOptions, Subscription, version_tag};
use iroh_share_node::fetch::{export, fetch, target_path};
use iroh_share_node::node::{Node, load_or_create_secret_key};

use super::{fetch::report, serve, with_store};
use crate::cli::SubscribeArgs;

const RETRY: Duration = Duration::from_secs(10);

pub async fn run(data_dir: &Path, args: SubscribeArgs) -> Result<()> {
    std::fs::create_dir_all(&args.out_dir)
        .with_context(|| format!("creating {}", args.out_dir.display()))?;
    with_store(data_dir, |store| async move {
        let node = serve::start(data_dir, &store).await?;
        let key = load_or_create_secret_key(data_dir).context("loading the node key")?;
        let opts = SubscribeOptions {
            pull_interval: args.pull_interval,
        };
        let mut sub = Subscription::join(&node, key, &args.ticket, opts).await?;
        println!("node    {}", node.endpoint().id());
        println!("channel {}", sub.channel());
        if let Some(current) = sub.current() {
            println!("have    #{} {}", current.seq(), current.announcement.name);
        }
        eprintln!("subscribed; press Ctrl-C to stop");

        let shutdown = serve::shutdown_signal();
        tokio::pin!(shutdown);
        let mut retry: Option<Announced> = None;
        loop {
            let next = tokio::select! {
                signal = &mut shutdown => {
                    eprintln!("stopping");
                    node.shutdown().await?;
                    return Ok(signal?);
                }
                next = sub.next() => next?,
                _ = tokio::time::sleep(RETRY), if retry.is_some() => {
                    retry.take().expect("guarded by the select condition")
                }
            };
            retry = None;
            if let Err(e) = update(&store, &node, &mut sub, &next, &args).await {
                eprintln!(
                    "#{} failed: {e:#}; retrying in {}s",
                    next.seq(),
                    RETRY.as_secs()
                );
                retry = Some(next);
            }
        }
    })
    .await
}

async fn update(
    store: &Store,
    node: &Node,
    sub: &mut Subscription,
    a: &Announced,
    args: &SubscribeArgs,
) -> Result<()> {
    println!("== #{} {}", a.seq(), a.announcement.name);
    let tag = version_tag(sub.channel(), a.seq());
    let fetched = fetch(
        store,
        node.endpoint(),
        &sub.source(a),
        Some(&tag),
        &mut |_| {},
    )
    .await
    .context("fetching")?;
    let out = target_path(Some(&args.out_dir), &fetched.meta)?;
    export(store, fetched.root, &out)
        .await
        .with_context(|| format!("exporting to {}", out.display()))?;
    sub.complete(a).await?;
    report(&fetched, &out);
    if let Some(cmd) = &args.exec {
        run_hook(cmd, sub.channel(), a, &out).await;
    }
    Ok(())
}

async fn run_hook(cmd: &str, channel: &str, a: &Announced, file: &Path) {
    #[cfg(unix)]
    let mut command = tokio::process::Command::new("sh");
    #[cfg(unix)]
    command.arg("-c").arg(cmd);
    #[cfg(not(unix))]
    let mut command = tokio::process::Command::new("cmd");
    #[cfg(not(unix))]
    command.arg("/C").arg(cmd);
    let status = command
        .env("IROH_SHARE_CHANNEL", channel)
        .env("IROH_SHARE_SEQ", a.seq().to_string())
        .env("IROH_SHARE_ROOT", a.root().to_string())
        .env("IROH_SHARE_FILE", file)
        .status()
        .await;
    match status {
        Ok(s) if s.success() => println!("hook    ok"),
        Ok(s) => eprintln!("hook failed: {s}"),
        Err(e) => eprintln!("hook could not start: {e}"),
    }
}
