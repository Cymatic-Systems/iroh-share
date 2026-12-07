mod cli;
mod commands;
mod logging;

use anyhow::Result;
use clap::Parser;

use crate::cli::{Cli, Command};

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    logging::init(cli.verbose, cli.quiet);
    // Resolved up front but only required by commands that touch the store.
    let data_dir = cli.data_dir();

    match cli.command {
        Command::Info => {
            commands::info::run(&data_dir?);
            Ok(())
        }
        Command::Analyze(args) => commands::analyze::run(args).await,
        Command::Add(args) => commands::add::run(&data_dir?, args).await,
        Command::Export(args) => commands::export::run(&data_dir?, args).await,
        Command::List => commands::list::run(&data_dir?).await,
        Command::Share(args) => commands::serve::share(&data_dir?, args).await,
        Command::Serve => commands::serve::serve(&data_dir?).await,
        Command::Fetch(args) => commands::fetch::run(&data_dir?, args).await,
        Command::Publish(args) => commands::publish::run(&data_dir?, args).await,
        Command::Subscribe(args) => commands::subscribe::run(&data_dir?, args).await,
    }
}
