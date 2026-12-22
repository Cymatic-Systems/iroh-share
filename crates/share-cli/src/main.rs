mod cli;
mod commands;
mod config;
mod logging;

use anyhow::Result;
use clap::Parser;

use crate::cli::{Cli, Command};
use crate::commands::Ctx;
use crate::config::Config;

#[tokio::main]
async fn main() -> Result<()> {
    let mut cli = Cli::parse();
    logging::init(cli.verbose, cli.quiet, cli.log_format);
    let command = std::mem::replace(&mut cli.command, Command::Info);
    // Resolved lazily: `analyze` needs neither a data directory nor a config.
    let ctx = || -> Result<Ctx> {
        let data_dir = cli.data_dir()?;
        let config = Config::load(&data_dir, cli.config.as_deref())?;
        Ok(Ctx { data_dir, config })
    };

    match command {
        Command::Info => commands::info::run(&cli.data_dir()?, cli.config.as_deref()),
        Command::Analyze(args) => commands::analyze::run(args).await,
        Command::Add(args) => commands::add::run(&ctx()?, args).await,
        Command::Export(args) => commands::export::run(&ctx()?, args).await,
        Command::List => commands::list::run(&ctx()?).await,
        Command::Share(args) => commands::serve::share(&ctx()?, args).await,
        Command::Serve => commands::serve::serve(&ctx()?).await,
        Command::Fetch(args) => commands::fetch::run(&ctx()?, args).await,
        Command::Publish(args) => commands::publish::run(&ctx()?, args).await,
        Command::Distribute(args) => commands::distribute::run(&ctx()?, args).await,
        Command::Subscribe(args) => commands::subscribe::run(&ctx()?, args).await,
        Command::Daemon => commands::daemon::run(&ctx()?).await,
    }
}
