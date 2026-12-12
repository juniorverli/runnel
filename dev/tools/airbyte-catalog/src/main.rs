mod licence;
mod normalize;
mod registry;
mod report;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

use crate::registry::{FetchOptions, fetch_registries};
use crate::report::{ReportOptions, generate_report};

#[derive(Parser)]
#[command(
    name = "airbyte-catalog",
    about = "Inventory Airbyte connector catalogs"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Fetch the public OSS and Cloud registry snapshots into a local cache.
    Fetch {
        #[arg(long, default_value = "target/airbyte-catalog")]
        cache_dir: PathBuf,
        #[arg(long, default_value_t = 16 * 1024 * 1024)]
        max_bytes: u64,
        #[arg(long, default_value_t = 60)]
        timeout_secs: u64,
    },
    /// Generate the normalized inventory from a pinned local cache.
    Report {
        #[arg(long, default_value = "target/airbyte-catalog")]
        cache_dir: PathBuf,
        #[arg(
            long,
            default_value = "docs/compatibility/airbyte-connector-catalog.json"
        )]
        out_json: PathBuf,
        #[arg(
            long,
            default_value = "docs/compatibility/airbyte-connector-catalog.md"
        )]
        out_md: PathBuf,
        #[arg(long)]
        previous: Option<PathBuf>,
    },
}

fn main() -> ExitCode {
    let result = match Cli::parse().command {
        Command::Fetch {
            cache_dir,
            max_bytes,
            timeout_secs,
        } => fetch_registries(&FetchOptions {
            cache_dir,
            max_bytes,
            timeout_secs,
        }),
        Command::Report {
            cache_dir,
            out_json,
            out_md,
            previous,
        } => generate_report(&ReportOptions {
            cache_dir,
            out_json,
            out_md,
            previous,
        }),
    };
    match result {
        Ok(message) => {
            println!("{message}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("airbyte-catalog: {error}");
            ExitCode::FAILURE
        }
    }
}
