use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};
use iroh_share_node::channel::{
    Announced, ChannelTicket, SubscribeOptions, Subscription, version_tag,
};
use iroh_share_node::fetch::{Fetched, export, fetch, target_path};

use super::{Ctx, Env, Output, Stats, fetch::report, serve, with_store};
use crate::cli::SubscribeArgs;

const RETRY: Duration = Duration::from_secs(10);

/// One channel followed into a directory.
pub(super) struct Follow {
    pub ticket: ChannelTicket,
    pub out_dir: PathBuf,
    pub exec: Option<String>,
    pub pull_interval: Duration,
}

pub async fn run(ctx: &Ctx, args: SubscribeArgs) -> Result<()> {
    let job = Follow {
        ticket: args.ticket,
        out_dir: args.out_dir,
        exec: args.exec,
        pull_interval: args.pull_interval,
    };
    with_store(ctx, |store| async move {
        let node = serve::start(ctx, &store).await?;
        let env = Env::new(ctx, &store, &node, Output::Console)?;
        let result = tokio::select! {
            signal = serve::shutdown_signal() => {
                eprintln!("stopping");
                signal.map_err(Into::into)
            }
            r = follow(&env, &job) => r,
        };
        node.shutdown().await?;
        result
    })
    .await
}

/// Fetches and exports every new version of the channel. Returns only on errors that retrying
/// can't fix.
pub(super) async fn follow(env: &Env, job: &Follow) -> Result<()> {
    std::fs::create_dir_all(&job.out_dir)
        .with_context(|| format!("creating {}", job.out_dir.display()))?;
    let opts = SubscribeOptions {
        pull_interval: job.pull_interval,
    };
    let mut sub = Subscription::join(&env.node, env.key.clone(), &job.ticket, opts).await?;
    let current = sub.current();
    match env.output {
        Output::Console => {
            println!("node    {}", env.node.endpoint().id());
            println!("channel {}", sub.channel());
            if let Some(c) = &current {
                println!("have    #{} {}", c.seq(), c.announcement.name);
            }
            eprintln!("subscribed; press Ctrl-C to stop");
        }
        Output::Log => tracing::info!(
            channel = sub.channel(),
            have = current.as_ref().map(Announced::seq),
            "subscribed"
        ),
    }

    let mut retry: Option<Announced> = None;
    loop {
        let next = tokio::select! {
            next = sub.next() => next?,
            _ = tokio::time::sleep(RETRY), if retry.is_some() => {
                retry.take().expect("guarded by the select condition")
            }
        };
        retry = None;
        if let Err(e) = update(env, &mut sub, &next, job).await {
            Stats::add(&env.stats.update_failures, 1);
            let (seq, secs) = (next.seq(), RETRY.as_secs());
            match env.output {
                Output::Console => eprintln!("#{seq} failed: {e:#}; retrying in {secs}s"),
                Output::Log => tracing::warn!(
                    channel = sub.channel(),
                    seq,
                    error = format!("{e:#}"),
                    retry_secs = secs,
                    "update failed"
                ),
            }
            retry = Some(next);
        }
    }
}

async fn update(env: &Env, sub: &mut Subscription, a: &Announced, job: &Follow) -> Result<()> {
    if env.output == Output::Console {
        println!("== #{} {}", a.seq(), a.announcement.name);
    }
    let tag = version_tag(sub.channel(), a.seq());
    let fetched = fetch(
        &env.store,
        env.node.endpoint(),
        &sub.source(a),
        Some(&tag),
        &mut |_| {},
    )
    .await
    .context("fetching")?;
    let out = target_path(Some(&job.out_dir), &fetched.meta)?;
    export(&env.store, fetched.root, &out)
        .await
        .with_context(|| format!("exporting to {}", out.display()))?;
    sub.complete(a).await?;
    record(env, sub.channel(), a, &fetched, &out);
    if let Some(cmd) = &job.exec {
        run_hook(env, cmd, sub.channel(), a, &out).await;
    }
    env.prune(sub.channel()).await;
    Ok(())
}

fn record(env: &Env, channel: &str, a: &Announced, fetched: &Fetched, out: &Path) {
    let stats = &env.stats;
    Stats::add(&stats.versions_fetched, 1);
    Stats::add(&stats.chunks_fetched, fetched.fetched_chunks);
    Stats::add(&stats.bytes_fetched, fetched.fetched_bytes);
    Stats::add(&stats.chunks_reused, fetched.reused_chunks);
    match env.output {
        Output::Console => report(fetched, out),
        Output::Log => tracing::info!(
            channel,
            seq = a.seq(),
            name = fetched.meta.name,
            root = %fetched.root,
            fetched_chunks = fetched.fetched_chunks,
            fetched_bytes = fetched.fetched_bytes,
            reused_chunks = fetched.reused_chunks,
            providers = fetched.served.len(),
            file = %out.display(),
            "updated"
        ),
    }
}

async fn run_hook(env: &Env, cmd: &str, channel: &str, a: &Announced, file: &Path) {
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
        .kill_on_drop(true)
        .status()
        .await;
    let error = match status {
        Ok(s) if s.success() => None,
        Ok(s) => Some(s.to_string()),
        Err(e) => Some(format!("could not start: {e}")),
    };
    match (error, env.output) {
        (None, Output::Console) => println!("hook    ok"),
        (None, Output::Log) => tracing::info!(channel, seq = a.seq(), "hook ok"),
        (Some(error), output) => {
            Stats::add(&env.stats.hook_failures, 1);
            match output {
                Output::Console => eprintln!("hook failed: {error}"),
                Output::Log => tracing::warn!(channel, seq = a.seq(), error, "hook failed"),
            }
        }
    }
}
