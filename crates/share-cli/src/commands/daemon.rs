use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use iroh_share_node::channel::Publisher;
use tokio::task::JoinSet;

use super::distribute::{self, Distribution};
use super::publish::{self, Job};
use super::subscribe::{self, Follow};
use super::{Ctx, Env, Output, Stats, serve, with_store};

/// `daemon`: serves the store and runs every `[[publish]]`, `[[distribute]]` and `[[subscribe]]`
/// entry of the config until SIGTERM or Ctrl-C. Exits with an error if any of them fails for
/// good, so a service manager can restart it.
pub async fn run(ctx: &Ctx) -> Result<()> {
    let config = &ctx.config;
    if config.publish.is_empty() && config.distribute.is_empty() && config.subscribe.is_empty() {
        tracing::warn!(
            "no [[publish]], [[distribute]] or [[subscribe]] entries in the config; only serving"
        );
    }
    let mut jobs = Vec::new();
    for entry in &config.publish {
        let job = Job {
            channel: entry.channel.clone(),
            file: entry.file.clone(),
            strategy: config.strategy(entry.cdc, entry.zip)?,
        };
        jobs.push((job, entry.poll()));
    }
    let mut distributions = Vec::new();
    for entry in &config.distribute {
        let job = Distribution {
            channel: entry.channel.clone(),
            source: entry.source()?,
            strategy: config.strategy(entry.cdc, entry.zip)?,
            executable: entry.executable,
        };
        distributions.push((job, entry.poll()));
    }
    distribute::clear_staging(&ctx.data_dir);

    with_store(ctx, |store| async move {
        let node = serve::start(ctx, &store).await?;
        let env = Env::new(ctx, &store, &node, Output::Log)?;
        let id = node.endpoint().id();
        println!("node    {id}");
        tracing::info!(node = %id, "started");

        let mut tasks: JoinSet<Result<()>> = JoinSet::new();
        for (job, poll) in jobs {
            let publisher = Publisher::new(&node, env.key.clone(), &job.channel).await?;
            let ticket = publisher.ticket();
            println!("publish {} {ticket}", job.channel);
            tracing::info!(channel = job.channel, file = %job.file.display(), %ticket, "publishing");
            let env = env.clone();
            tasks.spawn(async move {
                match publish::watch(&env, &publisher, &job, poll, None).await {}
            });
        }
        for (job, poll) in distributions {
            let publisher = Publisher::new(&node, env.key.clone(), &job.channel).await?;
            let ticket = publisher.ticket();
            println!("distribute {} {ticket}", job.channel);
            tracing::info!(channel = job.channel, url = job.source.url(), %ticket, "distributing");
            let env = env.clone();
            tasks.spawn(async move {
                match distribute::watch(&env, &publisher, &job, poll).await {}
            });
        }
        for entry in &config.subscribe {
            let job = Follow {
                ticket: entry.ticket.clone(),
                out_dir: entry.out_dir.clone(),
                exec: entry.exec.clone(),
                pull_interval: entry.pull_interval(),
            };
            let env = env.clone();
            tasks.spawn(async move {
                let channel = job.ticket.channel().to_string();
                subscribe::follow(&env, &job)
                    .await
                    .with_context(|| format!("following {channel}"))
            });
        }
        tasks.spawn(log_stats(env.clone(), config.stats_interval()));

        let result = tokio::select! {
            signal = serve::shutdown_signal() => {
                tracing::info!("stopping");
                signal.map_err(Into::into)
            }
            Some(done) = tasks.join_next() => match done {
                Ok(Ok(())) => Err(anyhow!("a task stopped unexpectedly")),
                Ok(Err(e)) => Err(e),
                Err(e) => Err(anyhow!("a task panicked: {e}")),
            },
        };
        tasks.shutdown().await;
        node.shutdown().await?;
        result
    })
    .await
}

async fn log_stats(env: Env, interval: Duration) -> Result<()> {
    let mut ticks = tokio::time::interval(interval);
    ticks.tick().await;
    loop {
        ticks.tick().await;
        let s = &env.stats;
        let socket = &env.node.endpoint().metrics().socket;
        let sent = socket.send_ipv4.get() + socket.send_ipv6.get() + socket.send_relay.get();
        let received = socket.recv_data_ipv4.get()
            + socket.recv_data_ipv6.get()
            + socket.recv_data_relay.get();
        let connections = socket
            .num_conns_opened
            .get()
            .saturating_sub(socket.num_conns_closed.get());
        tracing::info!(
            versions_published = Stats::get(&s.versions_published),
            publish_failures = Stats::get(&s.publish_failures),
            bytes_downloaded = Stats::get(&s.bytes_downloaded),
            versions_fetched = Stats::get(&s.versions_fetched),
            chunks_fetched = Stats::get(&s.chunks_fetched),
            bytes_fetched = Stats::get(&s.bytes_fetched),
            chunks_reused = Stats::get(&s.chunks_reused),
            update_failures = Stats::get(&s.update_failures),
            hook_failures = Stats::get(&s.hook_failures),
            bytes_sent = sent,
            bytes_received = received,
            connections,
            connections_rejected = env.node.rejected_connections(),
            "stats"
        );
    }
}
