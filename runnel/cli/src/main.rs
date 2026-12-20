//! The `runnel` binary: argument parsing, adapter composition, destination
//! registration, and command dispatch. Each command lives in `commands`.
#[cfg(test)]
#[path = "../tests/unit/command_telemetry.rs"]
mod command_telemetry_tests;
mod commands;
#[cfg(test)]
#[path = "../tests/unit/tests.rs"]
mod tests;

use runnel_runtime::exit::EXIT_NOT_STARTED;
use std::{path::PathBuf, process::ExitCode};

use clap::{CommandFactory, Parser, Subcommand};
use commands::destination::DestinationArgs;
use commands::discover::DiscoverArgs;
use commands::execute::ExecutionArgs;
use commands::help::HelpArgs;
use commands::inspect::InspectArgs;
use commands::manifest::ManifestArgs;
use commands::pipeline::PipelineArgs;
use commands::read::ReadArgs;
use commands::repair::RepairArgs;
use commands::run::RunArgs;
use commands::serve::ServeArgs;
use commands::source::SourceArgs;
use commands::state::{StateArgs, StateCommand};
use commands::status::StatusArgs;

#[derive(Parser)]
#[command(
    name = "runnel",
    version,
    disable_help_subcommand = true,
    arg_required_else_help = true,
    about = "Extract data from APIs described by manifests and commit it to a destination"
)]
pub(crate) struct Cli {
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
    /// List and describe the destinations this binary compiles in, or check access to one.
    Destination(DestinationArgs),
    /// List and describe the source manifests: the ones this binary ships and the ones of a bundle.
    Source(SourceArgs),
    /// List the Pipeline files of a bundle, or write one Pipeline from flags and from what each manifest asks for.
    Pipeline(PipelineArgs),
    // Removed: `runnel pipeline create` replaces it, `source list` its listing and `manifest import`
    // its manifest flags. The hidden stub refuses with exit code 2 and names the new path.
    #[command(hide = true, disable_help_flag = true)]
    Init {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Inspect a manifest, pipeline, or run record file.
    Inspect(InspectArgs),
    /// Import a manifest, print its config schema, and bootstrap its schemas and pagination.
    Manifest(ManifestArgs),
    /// List the streams the source of a pipeline offers, with their schemas.
    Discover(DiscoverArgs),
    /// Exercise a bounded sample and discard records without destination or state writes.
    DryRun(ExecutionArgs),
    /// Run the check the manifest declares and discard the records it returns.
    Check(ExecutionArgs),
    /// Read the selected streams and print their records and the state the read reached.
    Read(ReadArgs),
    /// Run a pipeline: read its selected streams and commit them to its destination.
    Run(RunArgs),
    /// Extract a named period of one stream again, behind the live cursor, without moving it.
    Repair(RepairArgs),
    /// Explain a diagnostic code and how to resolve it.
    Explain {
        #[arg(value_name = "CODE")]
        code: String,
    },
    /// Generate shell completions (`bash`, `zsh`, `fish`).
    Completions {
        /// Target shell (`bash`, `zsh`, `fish`).
        #[arg(value_name = "SHELL")]
        shell: String,
    },
    /// Inspect one logical run through its pipeline-scoped commit pointer, or list the newest runs.
    Status(StatusArgs),
    // Moved to `runnel-ops`. These hidden stubs refuse with exit code 2 and name the new binary.
    #[command(hide = true, disable_help_flag = true)]
    History {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    #[command(hide = true, disable_help_flag = true)]
    Gc {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    #[command(hide = true, disable_help_flag = true)]
    Repartition {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    #[command(hide = true, disable_help_flag = true)]
    Attachments {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Show the committed state of a pipeline or reset the state of one stream.
    State(StateArgs),
    /// Maintain the Iceberg tables a destination publishes.
    Iceberg(commands::iceberg_maintenance::IcebergArgs),
    /// Serve authenticated on-demand HTTP run requests for a Cloud Run Service.
    Serve(ServeArgs),
    /// Print the SHA-256 digest of a serve token read from standard input, for the serve token digest variables.
    ServeTokenDigest(commands::serve_token_digest::ServeTokenDigestArgs),
    // Moved to their own executables. These hidden stubs refuse with exit code 2 and RNL-COMMAND-MOVED.
    #[command(hide = true, disable_help_flag = true)]
    Transform {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    #[command(hide = true, disable_help_flag = true)]
    Enrich {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<String>,
    },
    /// Validate a Pipeline document, with the Source and Destination documents it links,
    /// without network or cloud access.
    Validate {
        /// Pipeline document; it names its source and destination.
        #[arg(long)]
        pipeline: Option<PathBuf>,
        /// A serve project (`kind: serve`): check it and every Pipeline document it lists.
        #[arg(long, conflicts_with = "pipeline")]
        serve_project: Option<PathBuf>,
        /// Emit the report/diagnostics as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Print help for a command, or emit the command tree as JSON.
    Help(HelpArgs),
}

/// Effect and document annotations for every visible leaf command of `runnel`.
///
/// Kept right beside `Command`; the drift test checks that every visible leaf in `Cli::command()`
/// has an entry here, every entry matches a visible leaf, and every `effect_flags` flag exists.
pub(crate) const COMMAND_ANNOTATIONS: &[runnel_runtime::help::CommandAnnotation] = {
    use runnel_runtime::help::{CommandAnnotation as Ann, Effect, Reach};
    &[
        Ann {
            path: &["source", "list"],
            takes_documents: &["source_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["source", "describe"],
            takes_documents: &["source_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["source", "pull"],
            takes_documents: &["source_manifest:writes"],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["destination", "list"],
            takes_documents: &["destination_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["destination", "describe"],
            takes_documents: &["destination_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["destination", "check"],
            takes_documents: &["pipeline:reads", "destination_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["pipeline", "add"],
            takes_documents: &["pipeline:writes", "source_manifest:reads"],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["pipeline", "list"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["pipeline", "create"],
            takes_documents: &[
                "pipeline:writes",
                "source_manifest:writes",
                "destination_manifest:reads",
            ],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["inspect"],
            takes_documents: &["manifest:reads", "pipeline:reads", "run_record:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["manifest", "create"],
            takes_documents: &["source_manifest:writes"],
            effect: Effect::None,
            effect_flags: &[("--out", Effect::WritesFiles)],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["manifest", "import"],
            takes_documents: &["source_manifest:writes"],
            effect: Effect::None,
            effect_flags: &[("--out", Effect::WritesFiles)],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["manifest", "infer-schema"],
            takes_documents: &[
                "source_manifest:reads",
                "source_manifest:writes",
                "pipeline:reads",
            ],
            effect: Effect::None,
            effect_flags: &[
                ("--write", Effect::WritesFiles),
                ("--output", Effect::WritesFiles),
            ],
            reaches: &[Reach::Source],
            unavailable_feature: None,
        },
        Ann {
            path: &["manifest", "detect-pagination"],
            takes_documents: &[
                "source_manifest:reads",
                "source_manifest:writes",
                "pipeline:reads",
            ],
            effect: Effect::None,
            effect_flags: &[
                ("--write", Effect::WritesFiles),
                ("--output", Effect::WritesFiles),
            ],
            reaches: &[Reach::Source],
            unavailable_feature: None,
        },
        Ann {
            path: &["discover"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Source],
            unavailable_feature: None,
        },
        Ann {
            path: &["dry-run"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[("--record", Effect::WritesFiles)],
            reaches: &[Reach::Source],
            unavailable_feature: None,
        },
        Ann {
            path: &["check"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[("--record", Effect::WritesFiles)],
            reaches: &[Reach::Source],
            unavailable_feature: None,
        },
        Ann {
            path: &["read"],
            takes_documents: &["pipeline:reads", "source_manifest:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Source],
            unavailable_feature: None,
        },
        Ann {
            path: &["run"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["repair", "plan"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["repair", "run"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["repair", "list"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["repair", "abandon"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["explain"],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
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
            path: &["status"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["state", "show"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["state", "reset"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["iceberg", "maintain"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Deletes,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: if cfg!(feature = "iceberg-rest") {
                None
            } else {
                Some("iceberg")
            },
        },
        Ann {
            path: &["serve"],
            takes_documents: &["pipeline:reads", "serve_project:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[],
            reaches: &[Reach::Source, Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["serve-token-digest"],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["validate"],
            takes_documents: &["pipeline:reads", "serve_project:reads"],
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

/// How a command of `runnel` is covered by telemetry. Kept right beside [`COMMAND_ANNOTATIONS`];
/// the drift test checks that every visible leaf has exactly one entry here.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum CommandTelemetry {
    /// The wrapper in `main` starts the process telemetry once and observes the command: the span
    /// `operation`, one `runnel.commands` count, the finish event and, on exit code `2`, one start
    /// failure of `start_failure_class` unless the command counted it itself.
    Observed {
        operation: &'static str,
        start_failure_class: &'static str,
    },
    /// The command keeps its own span and counters (`run`, `serve`, `source pull`); the wrapper
    /// leaves it out so it is not counted twice.
    Own,
    /// No span, no counter: `help`, `completions` and `explain` only print.
    Skipped,
}

const fn observed(operation: &'static str) -> CommandTelemetry {
    CommandTelemetry::Observed {
        operation,
        start_failure_class: "other",
    }
}

/// The telemetry of every visible leaf command, by its path. An operation is `runnel.` and the
/// path with dots, and `_` for `-`, so the span of `dry-run` is `runnel.dry_run`.
pub(crate) const COMMAND_TELEMETRY: &[(&[&str], CommandTelemetry)] = &[
    (&["source", "list"], observed("runnel.source.list")),
    (&["source", "describe"], observed("runnel.source.describe")),
    (&["source", "pull"], CommandTelemetry::Own),
    (
        &["destination", "list"],
        observed("runnel.destination.list"),
    ),
    (
        &["destination", "describe"],
        observed("runnel.destination.describe"),
    ),
    (
        &["destination", "check"],
        observed("runnel.destination.check"),
    ),
    (&["pipeline", "add"], observed("runnel.pipeline.add")),
    (&["pipeline", "list"], observed("runnel.pipeline.list")),
    (&["pipeline", "create"], observed("runnel.pipeline.create")),
    (&["inspect"], observed("runnel.inspect")),
    (&["manifest", "create"], observed("runnel.manifest.create")),
    (&["manifest", "import"], observed("runnel.manifest.import")),
    (
        &["manifest", "infer-schema"],
        observed("runnel.manifest.infer_schema"),
    ),
    (
        &["manifest", "detect-pagination"],
        observed("runnel.manifest.detect_pagination"),
    ),
    (&["discover"], observed("runnel.discover")),
    (&["dry-run"], observed("runnel.dry_run")),
    (&["check"], observed("runnel.check")),
    (&["read"], observed("runnel.read")),
    (&["run"], CommandTelemetry::Own),
    (&["repair", "plan"], observed("runnel.repair.plan")),
    (&["repair", "run"], observed("runnel.repair.run")),
    (&["repair", "list"], observed("runnel.repair.list")),
    (&["repair", "abandon"], observed("runnel.repair.abandon")),
    (&["explain"], CommandTelemetry::Skipped),
    (&["completions"], CommandTelemetry::Skipped),
    (&["status"], observed("runnel.status")),
    (&["state", "show"], observed("runnel.state.show")),
    (&["state", "reset"], observed("runnel.state.reset")),
    (
        &["iceberg", "maintain"],
        observed("runnel.iceberg.maintain"),
    ),
    (&["serve"], CommandTelemetry::Own),
    (
        &["serve-token-digest"],
        observed("runnel.serve_token_digest"),
    ),
    (
        &["validate"],
        CommandTelemetry::Observed {
            operation: "runnel.validate",
            start_failure_class: "validation",
        },
    ),
    (&["help"], CommandTelemetry::Skipped),
];

/// The subcommand names the arguments select, outermost first, as Clap resolved them (an alias or
/// a flag before the command does not change it). Empty when the arguments do not parse.
fn invoked_path(args: &[std::ffi::OsString]) -> Vec<String> {
    let Ok(matches) = Cli::command().try_get_matches_from(args) else {
        return Vec::new();
    };
    let mut path = Vec::new();
    let mut current = &matches;
    while let Some((name, inner)) = current.subcommand() {
        path.push(name.to_owned());
        current = inner;
    }
    path
}

/// The telemetry of the leaf command `path` names; `None` for a hidden stub (a command that moved).
fn telemetry_of(path: &[String]) -> Option<&'static CommandTelemetry> {
    COMMAND_TELEMETRY
        .iter()
        .find(|(leaf, _)| {
            leaf.len() == path.len() && leaf.iter().zip(path).all(|(a, b)| *a == b.as_str())
        })
        .map(|(_, telemetry)| telemetry)
}

/// Register every destination adapter this binary compiles in with the core,
/// and declare each adapter (source or destination) its Cargo features left
/// out, so configuration and control state that select it fail naming the
/// feature. Idempotent; configuration loading and control-record reads rely on
/// it.
fn register_destinations() -> Result<(), &'static str> {
    // Every destination of this build, the Iceberg rules and secret syntaxes it loads with, and
    // the `runnel-view` source, whose origin is read through the store of its destination.
    runnel_destinations::register()?;
    #[cfg(feature = "postgres")]
    runnel_postgres::register().map_err(|_| "PostgreSQL source registration rejected")?;
    #[cfg(feature = "sheets")]
    runnel_sheets::register().map_err(|_| "Google Sheets source registration rejected")?;
    #[cfg(not(feature = "http"))]
    runnel_core::adapters::register_source_not_compiled("http");
    Ok(())
}

const ADAPTER_REGISTRATION_FAILED: &str = "RNL-DESTINATION-REGISTRATION-FAILED";

fn register_for_validation() -> Result<(), runnel_core::ValidationFailure> {
    register_destinations().map_err(|message| {
        runnel_core::ValidationFailure(vec![runnel_core::diagnostic(
            ADAPTER_REGISTRATION_FAILED,
            "configuration",
            "",
            message,
        )])
    })
}

fn registration_failure_exit(message: &str) -> ExitCode {
    eprintln!("{ADAPTER_REGISTRATION_FAILED} {message}");
    ExitCode::from(runnel_runtime::exit::EXIT_NOT_STARTED)
}

#[cfg(test)]
#[test]
fn adapter_registration_failure_exits_as_not_started() {
    assert_eq!(
        crate::registration_failure_exit("test adapter registration rejected"),
        std::process::ExitCode::from(EXIT_NOT_STARTED)
    );
}

/// Refuses a command that moved to `runnel-ops`. The arguments are not read, so no option
/// reaches the removed code, and the exit code is 2.
fn moved_to_ops(name: &str, _args: &[String]) -> ExitCode {
    eprintln!("RNL-COMMAND-MOVED: {name} moved to runnel-ops");
    ExitCode::from(EXIT_NOT_STARTED)
}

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
        (Some("status"), _, "--pipeline-id") => (
            "runnel status --help",
            "the pipeline id is read from the Pipeline document",
        ),
        (Some("status"), _, "--database") => (
            "runnel status --help",
            "the DuckDB path is read from the Pipeline document",
        ),
        (Some("state"), Some("reset"), "--pipeline-id") => (
            "runnel state reset --help",
            "the pipeline id is read from the Pipeline document",
        ),
        (Some("run"), _, "--control-database") => (
            "runnel run --help",
            "the control store is determined by the Pipeline document",
        ),
        (Some("serve"), _, "--control-database") => (
            "runnel serve --help",
            "the control store is determined by the Pipeline document",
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
    runnel_runtime::panic_hook::install();
    let cli = match parse_cli() {
        Ok(cli) => cli,
        Err(code) => return code,
    };
    // Before any other effect: an invalid level refuses the command with exit code 2.
    let level = match runnel_runtime::log::resolve_level(
        cli.log_level.as_deref(),
        std::env::var("RUNNEL_LOG_LEVEL").ok().as_deref(),
    ) {
        Ok(level) => level,
        Err(()) => {
            eprintln!("{}", runnel_runtime::log::INVALID_LEVEL_CODE);
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    runnel_runtime::log::set_level(
        if (cli.quiet || std::env::var("RUNNEL_QUIET").ok().as_deref() == Some("1"))
            && cli.log_level.is_none()
        {
            runnel_runtime::log::resolve_level(Some("error"), None).unwrap()
        } else {
            level
        },
    );
    // The exporters start once per process: through the wrapper for a command it observes, through
    // `source pull` for itself, and only as the log export otherwise (`run` and `serve` start
    // their own providers beside it).
    let args: Vec<std::ffi::OsString> = std::env::args_os().collect();
    let telemetry = telemetry_of(&invoked_path(&args));
    // The archive writer's collection warnings go through the same level filter as every event.
    runnel_core::commit::set_run_index_warning_sink(runnel_runtime::log::emit);
    if let Some(&CommandTelemetry::Observed {
        operation,
        start_failure_class,
    }) = telemetry
    {
        let _telemetry = runnel_runtime::telemetry::ProcessTelemetry::from_environment(
            env!("CARGO_BIN_NAME"),
            env!("CARGO_PKG_VERSION"),
        );
        return runnel_runtime::telemetry::observed_command(operation, start_failure_class, || {
            dispatch(cli)
        });
    }
    let starts_own_telemetry = match &cli.command {
        Command::Source(args) => args.starts_telemetry(),
        _ => false,
    };
    let _logs = (!starts_own_telemetry).then(|| {
        runnel_runtime::telemetry::LogExport::from_environment(
            env!("CARGO_BIN_NAME"),
            env!("CARGO_PKG_VERSION"),
        )
    });
    dispatch(cli)
}

/// The command, after the logging level and the telemetry are settled. The early returns are the
/// commands that need no adapter; the observed ones are inside the wrapper in [`main`], so their
/// refusals are counted too.
fn dispatch(cli: Cli) -> ExitCode {
    if let Command::Transform { args } = &cli.command {
        return commands::companion::moved(&commands::companion::TRANSFORM, args);
    }
    if let Command::Enrich { args } = &cli.command {
        return commands::companion::moved(&commands::companion::ENRICH, args);
    }
    if let Command::Explain { code } = &cli.command {
        return commands::explain::run(code);
    }
    if let Command::Help(args) = &cli.command {
        return commands::help::run(args, cli.json);
    }
    if let Command::ServeTokenDigest(args) = &cli.command {
        return commands::serve_token_digest::run(args);
    }
    if let Err(message) = register_destinations() {
        return registration_failure_exit(message);
    }
    match cli.command {
        Command::Destination(args) => commands::destination::run(args, cli.json),
        Command::Source(args) => commands::source::run(args, cli.json),
        Command::Pipeline(args) => commands::pipeline::run(args, cli.json),
        Command::Init { .. } => commands::moved(
            "init",
            "runnel pipeline create (runnel source list for --list-sources, runnel manifest import for --manifest and --openapi)",
        ),
        Command::Inspect(args) => commands::inspect::inspect(args, cli.json),
        Command::Manifest(args) => commands::manifest::run(args),
        Command::Discover(args) => commands::discover::discover(args),
        Command::DryRun(args) => commands::execute::execute(args, false),
        Command::Check(args) => commands::execute::execute(args, true),
        Command::Read(args) => commands::read::read(args),
        Command::Run(args) => commands::run::run(args),
        Command::Repair(args) => commands::repair::repair(args),
        Command::Status(args) => commands::status::status(args),
        Command::Attachments { args } => moved_to_ops("attachments", &args),
        Command::History { args } => moved_to_ops("history", &args),
        Command::Gc { args } => moved_to_ops("gc", &args),
        Command::Repartition { args } => moved_to_ops("repartition", &args),
        Command::State(args) => match args.command {
            StateCommand::Show(args) => commands::state_show::show_state(args),
            StateCommand::Reset(args) => commands::state::reset_state(args),
        },
        Command::Iceberg(args) => {
            #[cfg(feature = "iceberg-rest")]
            {
                commands::iceberg_maintenance::run(args)
            }
            #[cfg(not(feature = "iceberg-rest"))]
            {
                let _ = args;
                runnel_runtime::exit::command_not_compiled(
                    "runnel",
                    "iceberg maintain",
                    "iceberg",
                    cli.json,
                )
            }
        }
        Command::Serve(args) => commands::serve::serve(args),
        Command::Transform { .. } => {
            unreachable!("`runnel-transform` returns before the adapters register")
        }
        Command::Explain { .. } => unreachable!("`explain` returns before the adapters register"),
        Command::Help(_) => unreachable!("`help` returns before the adapters register"),
        Command::ServeTokenDigest(_) => {
            unreachable!("`serve-token-digest` returns before the adapters register")
        }
        Command::Completions { shell } => {
            let subcommands = runnel_runtime::help::top_level_subcommands(&Cli::command());
            let names: Vec<&str> = subcommands.iter().map(String::as_str).collect();
            runnel_runtime::exit::print_shell_completions("runnel", &shell, &names)
        }
        Command::Enrich { .. } => {
            unreachable!("`runnel-enrich` returns before the adapters register")
        }
        Command::Validate {
            serve_project: Some(serve_project),
            json,
            ..
        } => commands::validate::validate_serve_project(&serve_project, json),
        Command::Validate {
            pipeline,
            serve_project: None,
            json,
        } => commands::validate::validate(pipeline.as_deref(), json),
    }
}
