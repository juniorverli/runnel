//! The `runnel-transform` binary: the transform tool. `runnel-transform run` applies a pipeline's `transform` block
//! to what Runnel committed to GCS; `runnel-transform develop` runs one SQL file over a local Parquet file;
//! `runnel-transform validate` checks a pipeline and its SQL offline.

#[cfg(test)]
#[path = "../tests/unit/command_telemetry.rs"]
mod command_telemetry_tests;

use std::process::ExitCode;

use clap::{CommandFactory, Parser, Subcommand};
use runnel_runtime::cli as bootstrap;
use runnel_runtime::panic_hook;
use runnel_runtime::telemetry::{CommandTelemetry, observed};
use runnel_transform_cli::command::{self, RunArgs};
use runnel_transform_cli::describe::{DescribeArgs, describe};
use runnel_transform_cli::develop::{DevelopArgs, develop};
use runnel_transform_cli::serve::{ServeArgs, serve};
use runnel_transform_cli::validate::{ValidateArgs, validate};

#[derive(Parser)]
#[command(
    name = runnel_core::product::binary::TRANSFORM,
    version,
    disable_help_subcommand = true,
    arg_required_else_help = true,
    about = "Transform what Runnel committed: run a pipeline's SQL outputs, or develop SQL against a local Parquet file"
)]
struct Cli {
    /// Level of the structured events on stderr: `error`, `warn`, `info` (the default) or
    /// `debug`. Overrides `RUNNEL_TRANSFORM_LOG_LEVEL`.
    #[arg(long, alias = "log_level", global = true, value_name = "LEVEL")]
    log_level: Option<String>,
    /// Emit machine-readable JSON on stdout and errors on stderr.
    #[arg(long, global = true)]
    json: bool,
    /// Suppress non-error progress and info logs on stderr (mirrors `RUNNEL_TRANSFORM_QUIET=1`).
    #[arg(long, short = 'q', global = true)]
    quiet: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Apply a pipeline's transform stage to what Runnel committed, and write each output table
    /// to the GCS destination.
    Run(Box<RunArgs>),
    /// Run a transform when an upstream commit notification matches its rules.
    Serve(ServeArgs),
    /// Run one SQL file over one local Parquet input, then print the result or write it to Parquet.
    Develop(DevelopArgs),
    /// Check a transform pipeline's documents and SQL without network, store or lease: exit code
    /// 0 when valid, 2 when not.
    Validate(ValidateArgs),
    /// Print what a pipeline's transform stage reads and writes, offline: each input's relation,
    /// origin pipeline and stream, and each output's SQL file, primary key, schema and output
    /// pipeline id.
    Describe(DescribeArgs),
    /// Generate shell completions (`bash`, `zsh`, `fish`).
    Completions {
        /// Target shell (`bash`, `zsh`, `fish`).
        #[arg(value_name = "SHELL")]
        shell: String,
    },
    /// Print help for a command, or emit the command tree as JSON.
    Help {
        /// Command path to describe, e.g. `run`.
        #[arg(value_name = "COMMAND")]
        path: Vec<String>,
    },
}

/// Effect and document annotations for every visible leaf command of `runnel-transform`.
const COMMAND_ANNOTATIONS: &[runnel_runtime::help::CommandAnnotation] = {
    use runnel_runtime::help::{CommandAnnotation as Ann, Effect, Reach};
    &[
        Ann {
            path: &["run"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["serve"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesDestination,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["develop"],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[("--output", Effect::WritesFiles)],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["validate"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["describe"],
            takes_documents: &["pipeline:reads"],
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
            path: &["help"],
            takes_documents: &[],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
    ]
};

/// The telemetry of every visible leaf command of `runnel-transform`, by its path, beside
/// [`COMMAND_ANNOTATIONS`]. An observed command is the span `transform.` and its path with dots and
/// `_` for `-`; `run` and `serve` keep the spans of their own, and `completions` and `help` only
/// print. The table test checks that every visible leaf has exactly one entry.
const COMMAND_TELEMETRY: &runnel_runtime::telemetry::CommandTable = &[
    (&["run"], CommandTelemetry::Own),
    (&["serve"], CommandTelemetry::Own),
    (&["develop"], observed("transform.develop")),
    (
        &["validate"],
        CommandTelemetry::Observed {
            operation: "transform.validate",
            start_failure_class: "validation",
        },
    ),
    (&["describe"], observed("transform.describe")),
    (&["completions"], CommandTelemetry::Skipped),
    (&["help"], CommandTelemetry::Skipped),
];

fn main() -> ExitCode {
    // Before any other effect, so a panic anywhere writes its `runnel_panic` line.
    panic_hook::install();
    if let Some(code) =
        bootstrap::answer_version_json(env!("CARGO_BIN_NAME"), env!("CARGO_PKG_VERSION"))
    {
        return code;
    }
    let cli = match bootstrap::parse_cli::<Cli>(&[]) {
        Ok(cli) => cli,
        Err(code) => return code,
    };
    // Before any other effect: an invalid level refuses the command with exit code 2.
    if let Err(code) = bootstrap::start_logging(
        &bootstrap::TRANSFORM_LOG,
        cli.log_level.as_deref(),
        cli.quiet,
    ) {
        return code;
    }
    let _telemetry = bootstrap::start_telemetry(env!("CARGO_BIN_NAME"), env!("CARGO_PKG_VERSION"));
    // One span, count and finish event for each command that has none of its own.
    let telemetry = bootstrap::command_telemetry(Cli::command(), COMMAND_TELEMETRY);
    bootstrap::run_observed(telemetry, || dispatch(cli))
}

/// The command, inside the span of the wrapper in [`main`] when `COMMAND_TELEMETRY` observes it.
/// `run` and `serve` open their own spans here.
fn dispatch(cli: Cli) -> ExitCode {
    match cli.command {
        Command::Run(args) => {
            runnel_runtime::telemetry::command("transform.run", || command::run(&args))
        }
        Command::Serve(args) => {
            runnel_runtime::telemetry::command("transform.serve", || serve(&args))
        }
        Command::Develop(args) => develop(&args),
        Command::Validate(args) => validate(&args),
        Command::Describe(args) => describe(&args),
        Command::Completions { shell } => {
            let subcommands = runnel_runtime::help::top_level_subcommands(&Cli::command());
            let names: Vec<&str> = subcommands.iter().map(String::as_str).collect();
            runnel_runtime::exit::print_shell_completions(
                runnel_core::product::binary::TRANSFORM,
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
    fn u14_t24_transform_help_tree_has_no_drift() {
        verify_tree(&Cli::command(), COMMAND_ANNOTATIONS).unwrap_or_else(|errors| {
            panic!("runnel-transform help drifted:\n{}", errors.join("\n"))
        });
    }
}
