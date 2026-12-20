//! `runnel iceberg maintain`: expires the old snapshot references of the Iceberg tables a destination
//! publishes. It opens the catalog and reads the credential the way `runnel run` does, through
//! `iceberg_publication::maintain_destination`, so the maintenance commit uses the run's own catalog.
#[cfg(feature = "iceberg-rest")]
use runnel_runtime::exit::{EXIT_FAILURE, EXIT_NOT_STARTED, EXIT_SUCCESS};
use std::path::PathBuf;
#[cfg(feature = "iceberg-rest")]
use std::process::ExitCode;

#[derive(clap::Args)]
#[command(disable_help_subcommand = true, arg_required_else_help = true)]
pub(crate) struct IcebergArgs {
    #[command(subcommand)]
    pub(crate) command: IcebergCommand,
}

#[derive(clap::Subcommand)]
pub(crate) enum IcebergCommand {
    /// Expire old snapshot references, keeping every ref's snapshot and the newest snapshots.
    Maintain(MaintainArgs),
}

#[derive(clap::Args)]
#[cfg_attr(not(feature = "iceberg-rest"), allow(dead_code))]
pub(crate) struct MaintainArgs {
    /// Pipeline document; it names its source and destination.
    #[arg(long)]
    pipeline: Option<PathBuf>,
    /// Newest snapshots kept, by sequence number. Every ref's snapshot (`main`, other branches,
    /// tags) is kept as well. `main` counts among the newest when it is one of them. At least 1.
    #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(u32).range(1..))]
    retain_snapshots: u32,
}

#[cfg(feature = "iceberg-rest")]
pub(crate) fn run(args: IcebergArgs) -> ExitCode {
    let IcebergCommand::Maintain(args) = args.command;
    let loaded = match super::load_executable_pipeline(args.pipeline.as_deref()) {
        Ok(loaded) => loaded,
        Err(failure) => {
            eprintln!("runnel iceberg maintain configuration is invalid");
            eprint!("{}", failure.stderr_text());
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    let mut secrets = match super::composition::secrets() {
        Ok(secrets) => secrets,
        Err(_) => {
            eprintln!("runnel iceberg maintain could not open its secret store");
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    match runnel_runtime::iceberg_publication::maintain_destination(
        &loaded,
        &mut secrets,
        args.retain_snapshots as usize,
    ) {
        Ok(report) => {
            for line in &report.lines {
                println!("{line}");
            }
            let mut codes = report.refused;
            codes.sort_unstable();
            codes.dedup();
            if codes.is_empty() {
                ExitCode::from(EXIT_SUCCESS)
            } else {
                eprintln!("iceberg maintenance failed ({})", codes.join(", "));
                ExitCode::from(EXIT_FAILURE)
            }
        }
        Err(reason) => {
            eprintln!("iceberg maintenance failed ({reason})");
            ExitCode::from(EXIT_FAILURE)
        }
    }
}
