//! `iroh-share analyze OLD NEW`: dedup measurement (research §6 validation gate).

use std::fs::File;
use std::io::BufReader;
use std::path::Path;

use anyhow::{Context, Result};
use iroh_share_core::analyze::{Overlap, compare};
use iroh_share_core::chunk::Strategy;

use crate::cli::AnalyzeArgs;

pub async fn run(args: AnalyzeArgs) -> Result<()> {
    let strategies = args.strategies()?;
    // Fail fast on unreadable inputs before doing any work.
    open(&args.old)?;
    open(&args.new)?;

    let (old, new) = (args.old.clone(), args.new.clone());
    let results = tokio::task::spawn_blocking(move || -> Result<Vec<Overlap>> {
        strategies
            .into_iter()
            .map(|s| analyze_one(&old, &new, s))
            .collect()
    })
    .await
    .context("analysis task panicked")??;

    if args.json {
        print_json(&args, &results)
    } else {
        print_table(&args, &results);
        Ok(())
    }
}

fn analyze_one(old: &Path, new: &Path, strategy: Strategy) -> Result<Overlap> {
    let _span = tracing::debug_span!("analyze", %strategy).entered();
    let overlap = compare(
        BufReader::new(open(old)?),
        BufReader::new(open(new)?),
        strategy,
    )
    .with_context(|| format!("chunking with {strategy}"))?;
    tracing::debug!(needed_pct = overlap.needed_pct(), "done");
    Ok(overlap)
}

fn open(path: &Path) -> Result<File> {
    let file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    let meta = file
        .metadata()
        .with_context(|| format!("reading metadata of {}", path.display()))?;
    anyhow::ensure!(meta.is_file(), "{} is not a regular file", path.display());
    Ok(file)
}

fn print_json(args: &AnalyzeArgs, results: &[Overlap]) -> Result<()> {
    let rows = results
        .iter()
        .map(|o| {
            let mut row = serde_json::to_value(o)?;
            row["needed_pct"] = o.needed_pct().into();
            row["label"] = o.strategy.to_string().into();
            Ok(row)
        })
        .collect::<Result<Vec<_>>>()?;
    let report = serde_json::json!({
        "old": args.old.display().to_string(),
        "new": args.new.display().to_string(),
        "results": rows,
    });
    println!("{}", serde_json::to_string_pretty(&report)?);
    Ok(())
}

fn print_table(args: &AnalyzeArgs, results: &[Overlap]) {
    // Every row chunks the same two files, so sizes come from the first.
    if let Some(first) = results.first() {
        println!(
            "old: {} ({})",
            args.old.display(),
            fmt_bytes(first.old.bytes)
        );
        println!(
            "new: {} ({})",
            args.new.display(),
            fmt_bytes(first.new.bytes)
        );
        println!();
    }
    println!(
        "{:<16} {:>8} {:>8} {:>8} {:>12} {:>8}",
        "strategy", "chunks", "reused", "missing", "to fetch", "fetch %"
    );
    for o in results {
        println!(
            "{:<16} {:>8} {:>8} {:>8} {:>12} {:>7.1}%",
            o.strategy.to_string(),
            o.new.chunks,
            o.reused_chunks,
            o.missing_distinct_chunks,
            fmt_bytes(o.bytes_needed),
            o.needed_pct()
        );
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
