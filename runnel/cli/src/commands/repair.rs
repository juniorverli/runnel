//! `runnel repair`: extract a named period of one stream again and add what is missing behind the
//! live cursor, with its own state (`docs/reference/repair.md`).
//!
//! Four commands, one explicit path each: `plan` reads and resolves every default, `run` takes the
//! resolved arguments and commits one window at a time, `list` reads the repairs of the pipeline
//! and `abandon` ends one. What a repair is made of (range, windows, filter, commit) lives in the
//! core; the destination's runtime says whether it takes part and opens the state the commands read.
use std::path::PathBuf;
use std::process::ExitCode;

use runnel_core::commit::RepairDedup;

mod abandon;
mod list;
mod plan;
mod report;
mod run;
mod shared;

#[derive(clap::Args)]
pub(crate) struct RepairArgs {
    #[command(subcommand)]
    command: RepairCommand,
}

#[derive(clap::Subcommand)]
enum RepairCommand {
    /// Resolve a repair's range and arguments and print them, with the command that runs it. Writes nothing.
    Plan(plan::PlanArgs),
    /// Extract the range of a repair and commit it window by window.
    Run(run::RunArgs),
    /// List the open and complete repairs of a pipeline.
    List(list::ListArgs),
    /// End a repair: its committed windows stay, its range is released.
    Abandon(abandon::AbandonArgs),
}

/// `--dedup`: which rows of a window are written.
#[derive(Clone, Copy, clap::ValueEnum)]
#[value(rename_all = "snake_case")]
pub(crate) enum DedupArg {
    Replace,
    SkipExisting,
    WhenChanged,
}

impl DedupArg {
    fn dedup(self) -> RepairDedup {
        match self {
            Self::Replace => RepairDedup::Replace,
            Self::SkipExisting => RepairDedup::SkipExisting,
            Self::WhenChanged => RepairDedup::WhenChanged,
        }
    }
}

/// The arguments every repair command shares.
#[derive(clap::Args, Clone)]
pub(crate) struct PipelineArgs {
    /// Pipeline document; it names its source and destination.
    #[arg(long)]
    pipeline: Option<PathBuf>,
}

/// The four repair commands. Their spans (`runnel.repair.plan|run|list|abandon`), the counter and
/// the start-failure count belong to the wrapper in `main`, which starts the process telemetry once
/// (`COMMAND_TELEMETRY`); nothing here starts it again, or a repair would be counted twice.
pub(crate) fn repair(args: RepairArgs) -> ExitCode {
    match args.command {
        RepairCommand::Plan(args) => plan::run(args),
        RepairCommand::Run(args) => run::run(args),
        RepairCommand::List(args) => list::run(args),
        RepairCommand::Abandon(args) => abandon::run(args),
    }
}

#[cfg(test)]
#[path = "../../tests/unit/commands/repair/tests.rs"]
mod tests;
