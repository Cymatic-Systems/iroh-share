use std::convert::Infallible;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::Result;
use iroh_share_core::chunk::Strategy;
use iroh_share_node::channel::Publisher;
use iroh_share_node::publish::Imported;

use super::{Ctx, Env, Output, Stats, add, fmt_bytes, serve, with_store};
use crate::cli::PublishArgs;

/// One file published as one channel.
pub(super) struct Job {
    pub channel: String,
    pub file: PathBuf,
    pub strategy: Strategy,
}

pub async fn run(ctx: &Ctx, args: PublishArgs) -> Result<()> {
    let job = Job {
        strategy: args.strategy(&ctx.config)?,
        channel: args.channel,
        file: args.file,
    };
    with_store(ctx, |store| async move {
        let node = serve::start(ctx, &store).await?;
        let env = Env::new(ctx, &store, &node, Output::Console)?;
        let publisher = Publisher::new(&node, env.key.clone(), &job.channel).await?;
        println!("node    {}", node.endpoint().id());
        println!("channel {}", job.channel);
        println!("ticket  {}", publisher.ticket());
        if let Err(e) = publish_once(&env, &publisher, &job).await {
            node.shutdown().await?;
            return Err(e);
        }
        if !args.watch {
            return serve::serve_until_stopped(node).await;
        }

        eprintln!("watching {}", job.file.display());
        eprintln!("serving; press Ctrl-C to stop");
        let attempted = stamp(&job.file);
        tokio::select! {
            signal = serve::shutdown_signal() => {
                eprintln!("stopping");
                node.shutdown().await?;
                Ok(signal?)
            }
            never = watch(&env, &publisher, &job, args.poll, attempted) => match never {},
        }
    })
    .await
}

/// Publishes the file whenever it changes, once it has stopped changing for one poll. A version
/// that fails to publish is retried only after the file changes again.
pub(super) async fn watch(
    env: &Env,
    publisher: &Publisher,
    job: &Job,
    poll: Duration,
    mut attempted: Option<Stamp>,
) -> Infallible {
    let mut seen = attempted;
    let mut ticks = tokio::time::interval(poll);
    loop {
        ticks.tick().await;
        let now = stamp(&job.file);
        if now.is_some() && now == seen && now != attempted {
            if let Err(e) = publish_once(env, publisher, job).await {
                Stats::add(&env.stats.publish_failures, 1);
                match env.output {
                    Output::Console => eprintln!("publish failed: {e:#}"),
                    Output::Log => tracing::warn!(
                        channel = job.channel,
                        error = format!("{e:#}"),
                        "publish failed"
                    ),
                }
            }
            attempted = now;
        }
        seen = now;
    }
}

async fn publish_once(env: &Env, publisher: &Publisher, job: &Job) -> Result<()> {
    let imported = add::add(&env.store, &job.file, Some(&job.channel), job.strategy).await?;
    announce(env, publisher, &job.channel, &imported).await
}

/// Announces `imported` as the next version of `channel`, unless it is the latest already, and
/// applies `[retention] keep`.
pub(super) async fn announce(
    env: &Env,
    publisher: &Publisher,
    channel: &str,
    imported: &Imported,
) -> Result<()> {
    match publisher.publish(imported).await? {
        Some(a) => {
            Stats::add(&env.stats.versions_published, 1);
            match env.output {
                Output::Console => println!(
                    "published #{} {} ({}) root {}: {} new chunks ({}), {} reused",
                    a.seq(),
                    a.announcement.name,
                    fmt_bytes(a.announcement.total_len),
                    a.root(),
                    imported.added_chunks,
                    fmt_bytes(imported.added_bytes),
                    imported.reused_chunks()
                ),
                Output::Log => tracing::info!(
                    channel,
                    seq = a.seq(),
                    name = a.announcement.name,
                    bytes = a.announcement.total_len,
                    root = %a.root(),
                    new_chunks = imported.added_chunks,
                    new_bytes = imported.added_bytes,
                    reused_chunks = imported.reused_chunks(),
                    "published"
                ),
            }
            env.prune(channel).await;
        }
        None => {
            let seq = publisher
                .latest()
                .expect("unchanged means there is a latest")
                .seq();
            match env.output {
                Output::Console => println!("unchanged: already published as #{seq}"),
                Output::Log => tracing::info!(channel, seq, "unchanged"),
            }
        }
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Stamp {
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
