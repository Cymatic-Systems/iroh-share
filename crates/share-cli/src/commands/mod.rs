pub mod add;
pub mod analyze;
pub mod export;
pub mod fetch;
pub mod info;
pub mod list;
pub mod publish;
pub mod serve;
pub mod subscribe;

use std::future::Future;
use std::path::Path;

use anyhow::{Context, Result};
use iroh_share_node::FsStore;

/// Runs `f` against the on-disk store, shutting it down afterwards so writes are flushed even
/// when `f` fails.
async fn with_store<T, F, Fut>(data_dir: &Path, f: F) -> Result<T>
where
    F: FnOnce(FsStore) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let store = iroh_share_node::store::open_store(data_dir)
        .await
        .context("opening the local store")?;
    let result = f(store.clone()).await;
    if let Err(e) = store.shutdown().await {
        tracing::warn!("store shutdown failed: {e}");
    }
    result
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
