//! The `runnel-ops` binary: operator commands that ship apart from the `runnel` runtime, so the
//! runtime binary carries no staged-object collection and no archive audit.
mod cancellation;
#[cfg(test)]
#[path = "../tests/unit/command_telemetry.rs"]
mod command_telemetry_tests;
mod commands;
mod register;
#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;

use std::process::ExitCode;

use clap::{CommandFactory, Parser, Subcommand};
use commands::attachments::AttachmentsArgs;
use commands::export::ExportArgs;
use commands::flat_parts::FlatPartsArgs;
use commands::gc::GcArgs;
use commands::history::HistoryArgs;
use commands::migrate::MigrateArgs;
use commands::repartition::RepartitionArgs;
use runnel_runtime::cli::{self as bootstrap, REASON_DUCKDB_PATH, REASON_PIPELINE_ID, RemovedFlag};
use runnel_runtime::panic_hook;
use runnel_runtime::telemetry::{CommandTelemetry, observed};

#[derive(Parser)]
#[command(
    name = runnel_core::product::binary::OPS,
    version,
    disable_help_subcommand = true,
    arg_required_else_help = true,
    about = "Operator commands for Runnel: staged-object collection, flat parts publication, archive chain audit, run index repair and output contract migration"
)]
struct Cli {
    /// Level of the structured events on stderr: `error`, `warn`, `info` (the default) or
    /// `debug`. Overrides `RUNNEL_LOG_LEVEL`.
    #[arg(long, alias = "log_level", global = true, value_name = "LEVEL")]
    log_level: Option<String>,
    /// Emit machine-readable JSON on stdout and errors on stderr.
    #[arg(long, global = true)]
    json: bool,
    /// Suppress non-error progress and info logs on stderr (mirrors `RUNNEL_QUIET=1`).
    #[arg(long, short = 'q', global = true)]
    quiet: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Inventory attachment metadata, or copy it with `sync`, from one pinned committed stream.
    Attachments(AttachmentsArgs),
    /// Export committed parts to a directory, or decode committed rows as JSON Lines.
    Export(ExportArgs),
    /// Finish the flat parts publication of a `layout: flat_parts` pipeline; --prune deletes stray names.
    FlatParts(FlatPartsArgs),
    /// List, or delete with --delete, staged GCS objects no commit references.
    Gc(GcArgs),
    /// Verify a pipeline's pointer and archive chain, or repair its run index.
    History(HistoryArgs),
    /// Move a destination's data to the current output contract version, in place; --dry-run writes nothing.
    Migrate(MigrateArgs),
    /// Plan or apply a source-independent rewrite of a committed object stream.
    Repartition(RepartitionArgs),
    /// Generate shell completions (`bash`, `zsh`, `fish`).
    Completions {
        /// Target shell (`bash`, `zsh`, `fish`).
        #[arg(value_name = "SHELL")]
        shell: String,
    },
    /// Print help for a command, or emit the command tree as JSON.
    Help {
        /// Command path to describe, e.g. `history audit`.
        #[arg(value_name = "COMMAND")]
        path: Vec<String>,
    },
}

/// Effect and document annotations for every visible leaf command of `runnel-ops`.
const COMMAND_ANNOTATIONS: &[runnel_runtime::help::CommandAnnotation] = {
    use runnel_runtime::help::{CommandAnnotation as Ann, Effect, Reach};
    &[
        Ann {
            path: &["attachments", "inventory"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["attachments", "sync"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Destination],
            unavailable_feature: if cfg!(all(feature = "gcs", feature = "http", unix)) {
                None
            } else if cfg!(feature = "gcs") {
                Some("http")
            } else {
                Some("gcs")
            },
        },
        Ann {
            path: &["export"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[("--out", Effect::WritesFiles)],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["flat-parts"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[("--prune", Effect::Deletes)],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["gc"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[("--delete", Effect::Deletes)],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["history", "audit"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["history", "index"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[
                ("--remove", Effect::ChangesState),
                ("--apply", Effect::ChangesState),
            ],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["migrate"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["repartition", "plan"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["repartition", "apply"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["completions"],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["help"],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
    ]
};

/// The telemetry of every visible leaf command of `runnel-ops`, by its path, beside
/// [`COMMAND_ANNOTATIONS`]. An observed command is the span `runnel-ops.` and its path with dots and
/// `_` for `-`. The commands that already had a span keep it, at the granularity they had: one span
/// for `history audit` and `history index`, one for `repartition plan` and `repartition apply`.
/// `completions` and `help` only print. The table test checks that every visible leaf has exactly
/// one entry.
const COMMAND_TELEMETRY: &runnel_runtime::telemetry::CommandTable = &[
    (
        &["attachments", "inventory"],
        observed("runnel-ops.attachments.inventory"),
    ),
    (
        &["attachments", "sync"],
        observed("runnel-ops.attachments.sync"),
    ),
    (&["export"], CommandTelemetry::Own),
    (&["flat-parts"], observed("runnel-ops.flat_parts")),
    (&["gc"], CommandTelemetry::Own),
    (&["history", "audit"], CommandTelemetry::Own),
    (&["history", "index"], CommandTelemetry::Own),
    (&["migrate"], CommandTelemetry::Own),
    (&["repartition", "plan"], CommandTelemetry::Own),
    (&["repartition", "apply"], CommandTelemetry::Own),
    (&["completions"], CommandTelemetry::Skipped),
    (&["help"], CommandTelemetry::Skipped),
];

/// The flags that `--pipeline` replaced, each refused with its replacement and the help of its
/// command (`runnel_runtime::cli::parse_cli`).
const REMOVED_FLAGS: &[RemovedFlag] = &[
    RemovedFlag {
        path: &["history", "audit"],
        flag: "--pipeline-id",
        reason: REASON_PIPELINE_ID,
    },
    RemovedFlag {
        path: &["history", "audit"],
        flag: "--database",
        reason: REASON_DUCKDB_PATH,
    },
    RemovedFlag {
        path: &["history", "index"],
        flag: "--pipeline-id",
        reason: REASON_PIPELINE_ID,
    },
    RemovedFlag {
        path: &["history", "index"],
        flag: "--database",
        reason: REASON_DUCKDB_PATH,
    },
    RemovedFlag {
        path: &["attachments", "inventory"],
        flag: "--pipeline-id",
        reason: REASON_PIPELINE_ID,
    },
    RemovedFlag {
        path: &["attachments", "sync"],
        flag: "--pipeline-id",
        reason: REASON_PIPELINE_ID,
    },
];

fn main() -> ExitCode {
    // Before any other effect, so a panic anywhere writes its `runnel_panic` line.
    panic_hook::install();
    register::register_destinations();
    let cli = match bootstrap::parse_cli::<Cli>(REMOVED_FLAGS) {
        Ok(cli) => cli,
        Err(code) => return code,
    };
    // Before any other effect: an invalid level refuses the command with exit code 2.
    if let Err(code) =
        bootstrap::start_logging(&bootstrap::RUNTIME_LOG, cli.log_level.as_deref(), cli.quiet)
    {
        return code;
    }
    let _telemetry = bootstrap::start_telemetry(env!("CARGO_BIN_NAME"), env!("CARGO_PKG_VERSION"));
    // One span, count and finish event for each command that has none of its own.
    let telemetry = bootstrap::command_telemetry(Cli::command(), COMMAND_TELEMETRY);
    bootstrap::run_observed(telemetry, || dispatch(cli))
}

/// The command, inside the span of the wrapper in [`main`] when `COMMAND_TELEMETRY` observes it.
/// `export`, `gc`, `history`, `migrate` and `repartition` open their own spans here.
fn dispatch(cli: Cli) -> ExitCode {
    match cli.command {
        Command::Attachments(args) => commands::attachments::attachments(args, cli.json),
        Command::Export(args) => runnel_runtime::telemetry::command("runnel-ops.export", || {
            commands::export::export(args, cli.json)
        }),
        Command::FlatParts(args) => commands::flat_parts::flat_parts(args),
        Command::Gc(args) => {
            runnel_runtime::telemetry::command("runnel-ops.gc", || commands::gc::gc(args))
        }
        Command::History(args) => runnel_runtime::telemetry::command("runnel-ops.history", || {
            commands::history::history(args)
        }),
        Command::Migrate(args) => runnel_runtime::telemetry::command("runnel-ops.migrate", || {
            commands::migrate::migrate(args)
        }),
        Command::Repartition(args) => {
            runnel_runtime::telemetry::command("runnel-ops.repartition", || {
                commands::repartition::repartition(args)
            })
        }
        Command::Completions { shell } => {
            let subcommands = runnel_runtime::help::top_level_subcommands(&Cli::command());
            let names: Vec<&str> = subcommands.iter().map(String::as_str).collect();
            runnel_runtime::exit::print_shell_completions(
                runnel_core::product::binary::OPS,
                &shell,
                &names,
            )
        }
        Command::Help { path } => runnel_runtime::help::run_help_command(
            &Cli::command(),
            COMMAND_ANNOTATIONS,
            &path,
            cli.json,
        ),
    }
}

#[cfg(test)]
mod help_drift_tests {
    use clap::CommandFactory;
    use runnel_runtime::help::verify_tree;

    use super::{COMMAND_ANNOTATIONS, Cli};

    #[test]
    fn u14_t24_runnel_ops_help_tree_has_no_drift() {
        verify_tree(&Cli::command(), COMMAND_ANNOTATIONS)
            .unwrap_or_else(|errors| panic!("runnel-ops help drifted:\n{}", errors.join("\n")));
    }
}
