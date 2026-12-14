//! Tracing setup. Logs go to stderr so stdout stays clean for command output.

use tracing_subscriber::EnvFilter;

use crate::cli::LogFormat;

const OUR_CRATES: [&str; 3] = ["iroh_share", "iroh_share_core", "iroh_share_node"];

/// Initialise the global subscriber. If `RUST_LOG` is set, it replaces the `-v`/`-q` levels.
pub fn init(verbose: u8, quiet: bool, format: LogFormat) {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(default_directives(verbose, quiet)));
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    match format {
        LogFormat::Text => builder.init(),
        LogFormat::Json => builder.json().flatten_event(true).init(),
    }
}

/// Dependencies stay quiet, because iroh warns about routine network conditions, while our own
/// crates get louder with each `-v`.
fn default_directives(verbose: u8, quiet: bool) -> String {
    let (global, ours) = match (quiet, verbose) {
        (true, _) => return "error".to_string(),
        (false, 0) => ("error", "info"),
        (false, 1) => ("warn", "debug"),
        (false, 2) => ("info", "trace"),
        (false, _) => return "trace".to_string(),
    };
    std::iter::once(global.to_string())
        .chain(OUR_CRATES.iter().map(|c| format!("{c}={ours}")))
        .collect::<Vec<_>>()
        .join(",")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directives_parse() {
        for (v, q) in [(0, false), (1, false), (2, false), (3, false), (0, true)] {
            let d = default_directives(v, q);
            EnvFilter::try_new(&d).unwrap_or_else(|e| panic!("bad directives {d:?}: {e}"));
        }
    }

    #[test]
    fn default_level() {
        assert_eq!(
            default_directives(0, false),
            "error,iroh_share=info,iroh_share_core=info,iroh_share_node=info"
        );
    }
}
