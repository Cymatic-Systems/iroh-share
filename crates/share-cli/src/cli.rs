use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::{ArgAction, Args, Parser, Subcommand};
use iroh_share_core::chunk::{ChunkerConfig, KIB, Strategy};
use iroh_share_node::{BlobTicket, EndpointAddr, EndpointId};

/// Delta-based artifact sharing over iroh, using content-defined chunking.
#[derive(Debug, Parser)]
#[command(name = "iroh-share", version)]
pub struct Cli {
    /// Directory for the blob store, node key and config.
    #[arg(long, global = true, env = "IROH_SHARE_DATA_DIR", value_name = "DIR")]
    pub data_dir: Option<PathBuf>,

    /// More log output (-v, -vv, -vvv). `RUST_LOG` overrides this.
    #[arg(short, long, global = true, action = ArgAction::Count, conflicts_with = "quiet")]
    pub verbose: u8,

    /// Only log errors.
    #[arg(short, long, global = true)]
    pub quiet: bool,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Show version and resolved paths.
    Info,
    /// Measure how much of NEW a peer holding OLD must fetch, per chunking strategy.
    Analyze(AnalyzeArgs),
    /// Chunk a file into the local store as a new version.
    Add(AddArgs),
    /// Reassemble a stored version into a file.
    Export(ExportArgs),
    /// List stored versions.
    List,
    /// Add a file, print a ticket for it and serve until Ctrl-C or SIGTERM.
    Share(AddArgs),
    /// Serve every stored version until Ctrl-C or SIGTERM, printing a ticket for each.
    Serve,
    /// Download a version, fetching only the chunks not already stored.
    Fetch(FetchArgs),
}

#[derive(Debug, Args)]
pub struct AddArgs {
    pub file: PathBuf,

    /// Tag to store the version under. Defaults to the file name; an existing tag is moved.
    #[arg(long)]
    pub tag: Option<String>,

    /// CDC average chunk size (e.g. 16k).
    #[arg(long = "cdc", value_name = "AVG", value_parser = parse_size, default_value = "16k")]
    pub cdc: u32,
}

impl AddArgs {
    pub fn strategy(&self) -> Result<Strategy> {
        let s = Strategy::Cdc(ChunkerConfig::with_avg(self.cdc));
        s.validate()
            .with_context(|| format!("unsupported strategy: {s}"))?;
        Ok(s)
    }
}

#[derive(Debug, Args)]
pub struct ExportArgs {
    /// Tag name or root hash.
    pub version: String,

    /// Output file, or a directory to write the version's original file name into.
    /// Defaults to the current directory.
    pub out: Option<PathBuf>,

    /// Overwrite the output file if it exists.
    #[arg(long)]
    pub force: bool,
}

#[derive(Debug, Args)]
pub struct FetchArgs {
    /// Ticket printed by `share` or `serve` on the providing node.
    pub ticket: BlobTicket,

    /// Output file, or a directory to write the version's original file name into.
    /// Defaults to the current directory.
    pub out: Option<PathBuf>,

    /// Another node to download from: its node ID, or any ticket it printed. Repeatable.
    #[arg(long = "from", value_name = "PROVIDER", value_parser = parse_provider)]
    pub providers: Vec<EndpointAddr>,

    /// Tag to store the version under. Defaults to the version's file name.
    #[arg(long)]
    pub tag: Option<String>,

    /// Overwrite the output file if it exists.
    #[arg(long)]
    pub force: bool,

    /// Keep serving the store afterwards, so others can fetch from this node too.
    #[arg(long)]
    pub serve: bool,
}

#[derive(Debug, Args)]
pub struct AnalyzeArgs {
    /// Previous version (what the peer already has).
    pub old: PathBuf,

    /// New version (what the peer wants).
    pub new: PathBuf,

    /// CDC average chunk size (e.g. 16k). Repeatable.
    #[arg(long = "cdc", visible_alias = "avg", value_name = "AVG", value_parser = parse_size)]
    pub cdc: Vec<u32>,

    /// Fixed-size chunking baseline with this chunk size. Repeatable.
    #[arg(long, value_name = "SIZE", value_parser = parse_size)]
    pub fixed: Vec<u32>,

    /// Print JSON instead of a table.
    #[arg(long)]
    pub json: bool,
}

impl AnalyzeArgs {
    pub fn strategies(&self) -> Result<Vec<Strategy>> {
        if self.cdc.is_empty() && self.fixed.is_empty() {
            return Ok(vec![
                Strategy::Fixed { size: 16 * KIB },
                Strategy::Cdc(ChunkerConfig::with_avg(16 * KIB)),
                Strategy::Cdc(ChunkerConfig::with_avg(4 * KIB)),
            ]);
        }
        let fixed = self.fixed.iter().map(|&size| Strategy::Fixed { size });
        let cdc = self
            .cdc
            .iter()
            .map(|&avg| Strategy::Cdc(ChunkerConfig::with_avg(avg)));
        fixed
            .chain(cdc)
            .map(|s| {
                s.validate()
                    .with_context(|| format!("unsupported strategy: {s}"))?;
                Ok(s)
            })
            .collect()
    }
}

impl Cli {
    pub fn data_dir(&self) -> Result<PathBuf> {
        match &self.data_dir {
            Some(dir) => Ok(dir.clone()),
            None => default_data_dir()
                .context("could not determine a default data directory; pass --data-dir"),
        }
    }
}

fn default_data_dir() -> Option<PathBuf> {
    directories::ProjectDirs::from("ie", "cymatic", "iroh-share")
        .map(|dirs| dirs.data_dir().to_path_buf())
}

fn parse_provider(s: &str) -> Result<EndpointAddr, String> {
    if let Ok(ticket) = s.parse::<BlobTicket>() {
        return Ok(ticket.addr().clone());
    }
    s.parse::<EndpointId>()
        .map(EndpointAddr::from)
        .map_err(|_| format!("{s:?} is neither a node ID nor a ticket"))
}

fn parse_size(s: &str) -> Result<u32, String> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let (num, unit) = s.split_at(split);
    let num: u64 = num
        .parse()
        .map_err(|_| format!("invalid size {s:?}: expected e.g. 16k, 4KiB or 65536"))?;
    let mult: u64 = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        other => return Err(format!("unknown size unit {other:?} in {s:?}")),
    };
    num.checked_mul(mult)
        .and_then(|n| u32::try_from(n).ok())
        .ok_or_else(|| format!("size {s:?} is too large"))
}

#[cfg(test)]
mod tests {
    use clap::CommandFactory;

    use super::*;

    #[test]
    fn cli_definition_is_valid() {
        Cli::command().debug_assert();
    }

    #[test]
    fn explicit_data_dir_wins() {
        let cli = Cli::try_parse_from(["iroh-share", "--data-dir", "/tmp/x", "info"]).unwrap();
        assert_eq!(cli.data_dir().unwrap(), PathBuf::from("/tmp/x"));
    }

    #[test]
    fn global_flags_after_subcommand() {
        let cli = Cli::try_parse_from(["iroh-share", "info", "-vv"]).unwrap();
        assert_eq!(cli.verbose, 2);
        assert!(!cli.quiet);
    }

    #[test]
    fn verbose_and_quiet_conflict() {
        assert!(Cli::try_parse_from(["iroh-share", "-v", "-q", "info"]).is_err());
    }

    #[test]
    fn fetch_rejects_malformed_ticket() {
        assert!(Cli::try_parse_from(["iroh-share", "fetch", "blobnotaticket"]).is_err());
    }

    #[test]
    fn fetch_providers_parse() {
        use iroh_share_node::{BlobFormat, Hash, SecretKey};
        let id = SecretKey::generate().public();
        let ticket = BlobTicket::new(id.into(), Hash::new(b"v"), BlobFormat::HashSeq).to_string();
        let id = id.to_string();
        let parse = |from: &str| {
            Cli::try_parse_from([
                "iroh-share",
                "fetch",
                &ticket,
                "--from",
                &ticket,
                "--from",
                from,
            ])
        };
        let Command::Fetch(args) = parse(&id).unwrap().command else {
            panic!("not fetch");
        };
        assert_eq!(args.providers.len(), 2);
        assert!(args.providers.iter().all(|a| a.id.to_string() == id));
        assert!(parse("nope").is_err());
    }

    #[test]
    fn sizes_parse() {
        for (input, want) in [
            ("65536", 65536),
            ("16k", 16384),
            ("16K", 16384),
            ("16KiB", 16384),
            ("4kb", 4096),
            ("1m", 1 << 20),
            ("2MiB", 2 << 20),
            ("512b", 512),
            (" 8k ", 8192),
        ] {
            assert_eq!(parse_size(input), Ok(want), "{input}");
        }
        for bad in ["", "k", "16x", "1.5k", "-4k", "5000000m"] {
            assert!(parse_size(bad).is_err(), "{bad:?} should fail");
        }
    }

    fn analyze(args: &[&str]) -> AnalyzeArgs {
        let argv = ["iroh-share", "analyze", "a", "b"].iter().chain(args);
        match Cli::try_parse_from(argv).unwrap().command {
            Command::Analyze(a) => a,
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn analyze_default_strategies_match_spike() {
        let labels: Vec<_> = analyze(&[])
            .strategies()
            .unwrap()
            .iter()
            .map(ToString::to_string)
            .collect();
        assert_eq!(labels, ["fixed 16KiB", "cdc avg 16KiB", "cdc avg 4KiB"]);
    }

    #[test]
    fn analyze_explicit_strategies() {
        let s = analyze(&["--cdc", "8k", "--avg", "64k", "--fixed", "4k"])
            .strategies()
            .unwrap();
        assert_eq!(
            s,
            [
                Strategy::Fixed { size: 4096 },
                Strategy::Cdc(ChunkerConfig::with_avg(8192)),
                Strategy::Cdc(ChunkerConfig::with_avg(65536)),
            ]
        );
    }

    #[test]
    fn analyze_rejects_out_of_range_cdc() {
        // avg 128 is below FastCDC's 256-byte minimum average.
        assert!(analyze(&["--cdc", "128"]).strategies().is_err());
        assert!(analyze(&["--fixed", "0"]).strategies().is_err());
    }
}
