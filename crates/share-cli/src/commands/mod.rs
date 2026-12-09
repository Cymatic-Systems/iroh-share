pub mod add;
pub mod analyze;
pub mod daemon;
pub mod export;
pub mod fetch;
pub mod info;
pub mod list;
pub mod publish;
pub mod serve;
pub mod subscribe;

use std::future::Future;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, Result};
use iroh_share_node::channel::prune_versions;
use iroh_share_node::node::{Node, load_or_create_secret_key};
use iroh_share_node::{FsStore, SecretKey, Store};

use crate::config::Config;

/// What commands that use the store need.
pub struct Ctx {
    pub data_dir: PathBuf,
    pub config: Config,
}

/// Runs `f` against the on-disk store, shutting it down afterwards so writes are flushed even
/// when `f` fails.
async fn with_store<T, F, Fut>(ctx: &Ctx, f: F) -> Result<T>
where
    F: FnOnce(FsStore) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let store = iroh_share_node::store::open_store_with(&ctx.data_dir, ctx.config.store_options())
        .await
        .context("opening the local store")?;
    let result = f(store.clone()).await;
    if let Err(e) = store.shutdown().await {
        tracing::warn!("store shutdown failed: {e}");
    }
    result
}

/// Where long-running work reports: the console for interactive commands, the log for `daemon`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Output {
    Console,
    Log,
}

/// Counters `daemon` logs periodically.
#[derive(Debug, Default)]
struct Stats {
    versions_fetched: AtomicU64,
    chunks_fetched: AtomicU64,
    bytes_fetched: AtomicU64,
    chunks_reused: AtomicU64,
    versions_published: AtomicU64,
    publish_failures: AtomicU64,
    update_failures: AtomicU64,
    hook_failures: AtomicU64,
}

impl Stats {
    fn add(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }

    fn get(counter: &AtomicU64) -> u64 {
        counter.load(Ordering::Relaxed)
    }
}

/// What a publishing or subscribing task needs; cheap to clone.
#[derive(Clone)]
struct Env {
    store: Store,
    node: Node,
    key: SecretKey,
    keep: Option<usize>,
    output: Output,
    stats: Arc<Stats>,
}

impl Env {
    fn new(ctx: &Ctx, store: &Store, node: &Node, output: Output) -> Result<Self> {
        Ok(Self {
            store: store.clone(),
            node: node.clone(),
            key: load_or_create_secret_key(&ctx.data_dir).context("loading the node key")?,
            keep: ctx.config.retention.keep,
            output,
            stats: Arc::default(),
        })
    }

    /// Applies `[retention] keep` to `channel`.
    async fn prune(&self, channel: &str) {
        let Some(keep) = self.keep else { return };
        match prune_versions(&self.store, channel, keep).await {
            Ok(pruned) if pruned.is_empty() => {}
            Ok(pruned) => match self.output {
                Output::Console => {
                    let seqs: Vec<String> = pruned.iter().map(|s| format!("#{s}")).collect();
                    println!("pruned  {}", seqs.join(", "));
                }
                Output::Log => tracing::info!(channel, ?pruned, "pruned old versions"),
            },
            Err(e) => tracing::warn!(channel, "pruning old versions failed: {e}"),
        }
    }
}

fn fmt_bytes(n: u64) -> String {
    const UNITS: [&str; 4] = ["KiB", "MiB", "GiB", "TiB"];
    if n < 1024 {
        return format!("{n} B");
    }
    let mut value = n as f64;
    let mut unit = "B";
    for u in UNITS {
        if value < 1024.0 {
            break;
        }
        value /= 1024.0;
        unit = u;
    }
    format!("{value:.2} {unit}")
}

#[cfg(test)]
mod tests {
    use super::fmt_bytes;

    #[test]
    fn bytes_formatting() {
        assert_eq!(fmt_bytes(0), "0 B");
        assert_eq!(fmt_bytes(1023), "1023 B");
        assert_eq!(fmt_bytes(1024), "1.00 KiB");
        assert_eq!(fmt_bytes(6_940_000), "6.62 MiB");
        assert_eq!(fmt_bytes(3 << 30), "3.00 GiB");
    }
}
