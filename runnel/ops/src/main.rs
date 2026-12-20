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
use runnel_runtime::exit::EXIT_NOT_STARTED;
use runnel_runtime::telemetry::{CommandTelemetry, observed};
use runnel_runtime::{log, panic_hook};

#[derive(Parser)]
#[command(
    name = "runnel-ops",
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

/// Extract up to two leading subcommand names from `args`, skipping global flags before them.
fn command_path_from_args(args: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut path = Vec::new();
    let mut iter = args.into_iter().skip(1);
    while let Some(arg) = iter.next() {
        if arg == "--" {
            break;
        }
        if path.is_empty() {
            if arg == "--log-level" || arg == "--log_level" {
                let _ = iter.next();
                continue;
            }
            if arg.starts_with('-') {
                continue;
            }
            path.push(arg);
        } else if arg.starts_with('-') {
            break;
        } else {
            path.push(arg);
            if path.len() == 2 {
                break;
            }
        }
    }
    path
}

/// If `error` is a removed location flag, return a diagnostic that names the flag, its
/// replacement (`--pipeline`), and the command's help path.
fn removed_flag_diagnostic(error: &clap::Error) -> Option<String> {
    if error.kind() != clap::error::ErrorKind::UnknownArgument {
        return None;
    }
    let raw = match error.get(clap::error::ContextKind::InvalidArg)? {
        clap::error::ContextValue::String(value) => value.as_str(),
        _ => return None,
    };
    let flag = raw.split('=').next().unwrap_or(raw);
    let path = command_path_from_args(std::env::args());
    let (help_path, reason) = match (
        path.first().map(String::as_str),
        path.get(1).map(String::as_str),
        flag,
    ) {
        (Some("history"), Some("audit"), "--pipeline-id") => (
            "runnel-ops history audit --help",
            "the pipeline id is read from the Pipeline document",
        ),
        (Some("history"), Some("audit"), "--database") => (
            "runnel-ops history audit --help",
            "the DuckDB path is read from the Pipeline document",
        ),
        (Some("history"), Some("index"), "--pipeline-id") => (
            "runnel-ops history index --help",
            "the pipeline id is read from the Pipeline document",
        ),
        (Some("history"), Some("index"), "--database") => (
            "runnel-ops history index --help",
            "the DuckDB path is read from the Pipeline document",
        ),
        (Some("attachments"), Some("inventory"), "--pipeline-id") => (
            "runnel-ops attachments inventory --help",
            "the pipeline id is read from the Pipeline document",
        ),
        (Some("attachments"), Some("sync"), "--pipeline-id") => (
            "runnel-ops attachments sync --help",
            "the pipeline id is read from the Pipeline document",
        ),
        _ => return None,
    };
    Some(format!(
        "error: `{flag}` was removed; pass `--pipeline` ({reason}). See `{help_path}`."
    ))
}

fn parse_cli() -> Result<Cli, ExitCode> {
    let args: Vec<std::ffi::OsString> = std::env::args_os().collect();
    Cli::try_parse_from(&args).map_err(|error| {
        if let Some(diagnostic) = removed_flag_diagnostic(&error) {
            eprintln!("{diagnostic}");
            return ExitCode::from(runnel_runtime::exit::EXIT_USAGE);
        }
        let cmd = <Cli as clap::CommandFactory>::command();
        let (code, to_stderr, text) = runnel_runtime::exit::format_cli_error(&cmd, &args, &error);
        if to_stderr {
            eprint!("{text}");
        } else {
            print!("{text}");
        }
        ExitCode::from(code)
    })
}

fn main() -> ExitCode {
    // Before any other effect, so a panic anywhere writes its `runnel_panic` line.
    panic_hook::install();
    register::register_destinations();
    let cli = match parse_cli() {
        Ok(cli) => cli,
        Err(code) => return code,
    };
    // Before any other effect: an invalid level refuses the command with exit code 2.
    let level = match log::resolve_level(
        cli.log_level.as_deref(),
        std::env::var("RUNNEL_LOG_LEVEL").ok().as_deref(),
    ) {
        Ok(level) => level,
        Err(()) => {
            eprintln!("{}", log::INVALID_LEVEL_CODE);
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    log::set_level(
        if (cli.quiet || std::env::var("RUNNEL_QUIET").ok().as_deref() == Some("1"))
            && cli.log_level.is_none()
        {
            log::resolve_level(Some("error"), None).unwrap()
        } else {
            level
        },
    );
    runnel_core::commit::set_run_index_warning_sink(log::emit);
    let _telemetry = runnel_runtime::telemetry::ProcessTelemetry::from_environment(
        env!("CARGO_BIN_NAME"),
        env!("CARGO_PKG_VERSION"),
    );
    // One span, count and finish event for each command that has none of its own.
    let args: Vec<std::ffi::OsString> = std::env::args_os().collect();
    let telemetry = runnel_runtime::telemetry::telemetry_of(
        COMMAND_TELEMETRY,
        &runnel_runtime::telemetry::invoked_path(Cli::command(), &args),
    );
    if let Some(&CommandTelemetry::Observed {
        operation,
        start_failure_class,
    }) = telemetry
    {
        return runnel_runtime::telemetry::observed_command(operation, start_failure_class, || {
            dispatch(cli)
        });
    }
    dispatch(cli)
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
            runnel_runtime::exit::print_shell_completions("runnel-ops", &shell, &names)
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
