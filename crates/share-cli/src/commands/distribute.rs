//! `distribute`: publishes an object from S3 (or a `file://` URL) as a channel. The object is
//! downloaded into the data directory, chunked into the local store like a published file, and
//! announced; subscribers fetch the chunks from this node over iroh as usual.

use std::convert::Infallible;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use iroh_share_core::chunk::Strategy;
use iroh_share_node::channel::Publisher;
use iroh_share_node::object::{ObjectSource, Revision};
use iroh_share_node::publish::{ImportOptions, import_with};

use super::publish::announce;
use super::{Ctx, Env, Output, Stats, fmt_bytes, fmt_error, serve, with_store};
use crate::cli::DistributeArgs;

/// Downloads are staged here, under the data directory, before they are imported.
pub const STAGING_DIR: &str = "staging";

/// One object published as one channel.
pub(super) struct Distribution {
    pub channel: String,
    pub source: ObjectSource,
    pub strategy: Strategy,
    pub executable: bool,
}

pub async fn run(ctx: &Ctx, args: DistributeArgs) -> Result<()> {
    let options = args.options.iter().cloned().collect();
    let job = Distribution {
        strategy: args.strategy(&ctx.config)?,
        source: ObjectSource::open(&args.url, &options)?,
        executable: args.executable,
        channel: args.channel,
    };
    iroh_share_core::channel::validate_name(&job.channel)?;
    clear_staging(&ctx.data_dir);
    with_store(ctx, |store| async move {
        let node = serve::start(ctx, &store).await?;
        let env = Env::new(ctx, &store, &node, Output::Console)?;
        let publisher = Publisher::new(&node, env.key.clone(), &job.channel).await?;
        println!("node    {}", node.endpoint().id());
        println!("channel {}", job.channel);
        println!("ticket  {}", publisher.ticket());
        eprintln!("watching {}", job.source.url());
        eprintln!("serving; press Ctrl-C to stop");
        tokio::select! {
            signal = serve::shutdown_signal() => {
                eprintln!("stopping");
                node.shutdown().await?;
                Ok(signal?)
            }
            never = watch(&env, &publisher, &job, args.poll) => match never {},
        }
    })
    .await
}

/// Removes downloads left behind by a process that was killed mid-import. Call it before any
/// distribution starts, since they share the directory.
pub(super) fn clear_staging(data_dir: &Path) {
    let dir = data_dir.join(STAGING_DIR);
    let Ok(entries) = std::fs::read_dir(&dir) else {
        return;
    };
    for entry in entries.flatten() {
        if entry.file_name().to_string_lossy().starts_with(".object-") {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

/// The longest wait between attempts while a distribution keeps failing, unless `poll` is
/// longer.
pub const MAX_BACKOFF: Duration = Duration::from_secs(300);

/// Checks the object every `poll` and publishes each new revision, starting with the current
/// one. Object stores replace objects atomically, so unlike `publish --watch` a revision is
/// taken as soon as it appears. One that fails is tried again after `poll`, and each further
/// failure in a row doubles the wait, up to [`MAX_BACKOFF`], so a broken object or bucket isn't
/// downloaded again every poll.
pub(super) async fn watch(
    env: &Env,
    publisher: &Publisher,
    job: &Distribution,
    poll: Duration,
) -> Infallible {
    let mut last: Option<Revision> = None;
    let mut missing = false;
    let mut failures: u32 = 0;
    loop {
        match distribute_once(env, publisher, job, last.as_ref()).await {
            Ok(Some(revision)) => {
                last = Some(revision);
                missing = false;
                failures = 0;
            }
            Ok(None) => {
                missing = false;
                failures = 0;
            }
            Err(e) if is_not_found(&e) => {
                // Not there yet, e.g. before the first build: say so once, then keep polling.
                if !missing {
                    report_missing(env, job);
                }
                missing = true;
                failures = 0;
            }
            Err(e) => {
                failures = failures.saturating_add(1);
                Stats::add(&env.stats.publish_failures, 1);
                let wait = backoff(poll, failures);
                match env.output {
                    Output::Console => {
                        eprintln!("distribute failed: {}; retrying in {wait:?}", fmt_error(&e));
                    }
                    Output::Log => tracing::warn!(
                        channel = job.channel,
                        url = job.source.url(),
                        error = fmt_error(&e),
                        failures,
                        retry_secs = wait.as_secs(),
                        "distribute failed"
                    ),
                }
            }
        }
        tokio::time::sleep(backoff(poll, failures)).await;
    }
}

/// The wait before the next attempt after `failures` failures in a row: `poll`, doubled for
/// each failure after the first, capped at [`MAX_BACKOFF`] or `poll`, whichever is longer.
fn backoff(poll: Duration, failures: u32) -> Duration {
    let doublings = failures.saturating_sub(1).min(31);
    poll.saturating_mul(1 << doublings)
        .min(MAX_BACKOFF.max(poll))
}

/// Downloads, imports and announces the object if it changed since `last`, returning the
/// revision it published.
async fn distribute_once(
    env: &Env,
    publisher: &Publisher,
    job: &Distribution,
    last: Option<&Revision>,
) -> Result<Option<Revision>> {
    let Some(fetched) = job.source.fetch_if_changed(last, &env.staging).await? else {
        return Ok(None);
    };
    let size = fetched.revision.size;
    Stats::add(&env.stats.bytes_downloaded, size);
    match env.output {
        Output::Console => println!("downloaded {} ({})", job.source.url(), fmt_bytes(size)),
        Output::Log => tracing::info!(
            channel = job.channel,
            url = job.source.url(),
            bytes = size,
            e_tag = fetched.revision.e_tag,
            "downloaded"
        ),
    }
    let opts = ImportOptions {
        name: Some(job.source.name().to_string()),
        executable: Some(job.executable),
    };
    let imported = import_with(
        &env.store,
        fetched.file.path(),
        job.strategy,
        &job.channel,
        opts,
    )
    .await
    .with_context(|| format!("importing {}", job.source.url()))?;
    let revision = fetched.revision.clone();
    drop(fetched);
    announce(env, publisher, &job.channel, &imported).await?;
    Ok(Some(revision))
}

fn is_not_found(e: &anyhow::Error) -> bool {
    matches!(
        e.downcast_ref::<iroh_share_node::Error>(),
        Some(iroh_share_node::Error::ObjectNotFound(_))
    )
}

fn report_missing(env: &Env, job: &Distribution) {
    match env.output {
        Output::Console => eprintln!("{} does not exist yet; waiting", job.source.url()),
        Output::Log => tracing::warn!(
            channel = job.channel,
            url = job.source.url(),
            "object does not exist yet; waiting"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_up_to_the_cap() {
        let poll = Duration::from_secs(10);
        let waits: Vec<u64> = (0..8).map(|n| backoff(poll, n).as_secs()).collect();
        assert_eq!(waits, [10, 10, 20, 40, 80, 160, 300, 300]);
        assert_eq!(backoff(poll, u32::MAX), MAX_BACKOFF);
    }

    #[test]
    fn a_long_poll_is_never_shortened() {
        let poll = Duration::from_secs(600);
        assert_eq!(backoff(poll, 0), poll);
        assert_eq!(backoff(poll, 5), poll);
        let tiny = Duration::from_millis(1);
        assert_eq!(backoff(tiny, 3), Duration::from_millis(4));
    }
}
