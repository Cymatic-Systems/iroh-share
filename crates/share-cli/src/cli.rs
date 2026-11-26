//! Command-line definition.

use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::{ArgAction, Parser, Subcommand};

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
}

impl Cli {
    /// The data directory: `--data-dir` / `IROH_SHARE_DATA_DIR`, else the platform default.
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
}
