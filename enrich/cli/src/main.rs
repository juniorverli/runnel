//! The `runnel-enrich` binary: the enrichment tool. `runnel-enrich run` enriches what Runnel committed, `runnel-enrich plan`
//! estimates a run, and `runnel-enrich validate` checks a pipeline's `enrich` stage offline.

#[cfg(test)]
#[path = "../tests/unit/command_telemetry.rs"]
mod command_telemetry_tests;

use runnel_runtime::exit::EXIT_NOT_STARTED;
use std::process::ExitCode;

use clap::{CommandFactory, Parser, Subcommand};
use runnel_enrich_cli::cache_prune::{CacheCommand, cache};
use runnel_enrich_cli::describe::{DescribeArgs, describe};
use runnel_enrich_cli::eval::{EvalArgs, eval};
use runnel_enrich_cli::ledger::{LedgerCommand, ledger};
use runnel_enrich_cli::plan::{PlanArgs, plan};
use runnel_enrich_cli::run::{RunArgs, run};
use runnel_enrich_cli::status::{StatusArgs, status};
use runnel_enrich_cli::taxonomy::{TaxonomyCommand, taxonomy};
use runnel_enrich_cli::validate::{ValidateArgs, validate};
use runnel_runtime::telemetry::{CommandTelemetry, observed};
use runnel_runtime::{log, panic_hook};

#[derive(Parser)]
#[command(
    name = "runnel-enrich",
    version,
    disable_help_subcommand = true,
    arg_required_else_help = true,
    about = "Enrich what Runnel committed: transcribe, summarize, score and classify each row with a model"
)]
struct Cli {
    /// Level of the structured events on stderr: `error`, `warn`, `info` (the default) or
    /// `debug`. Overrides `RUNNEL_ENRICH_LOG_LEVEL`.
    #[arg(long, alias = "log_level", global = true, value_name = "LEVEL")]
    log_level: Option<String>,
    /// Emit machine-readable JSON on stdout and errors on stderr.
    #[arg(long, global = true)]
    json: bool,
    /// Suppress non-error progress and info logs on stderr (mirrors `RUNNEL_ENRICH_QUIET=1`).
    #[arg(long, short = 'q', global = true)]
    quiet: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Enrich what Runnel committed: call the model for each input row and write each output table
    /// to the pipeline's GCS or local destination. Exit codes: 0 succeeded, 2 could not start, 3
    /// failed (budget, breaker, credentials), 4 cancelled.
    Run(Box<RunArgs>),
    /// Print what a run would call and cost: items, model calls, cache hits, tokens and USD. Nothing
    /// is paid and nothing is written.
    Plan(Box<PlanArgs>),
    /// Print what a stage holds in its control area, read only: its batch jobs and their phase, the
    /// installation ledger's holds for batch jobs and running runs, and the tokens used in
    /// the period at each level. No model is called and nothing is written or released.
    Status(StatusArgs),
    /// Check a pipeline's enrich stage, its taxonomy and prompt files and its output table
    /// schemas without network, store or lease: exit code 0 when valid, 2 when not.
    Validate(ValidateArgs),
    /// Print what a pipeline's enrich stage reads, calls and writes, offline: the input stream,
    /// what each operation reads, the model, the three token limits and, per output table, its complete
    /// schema and output pipeline id.
    Describe(DescribeArgs),
    /// Run one operation of a stage over a small labelled set for two or more models, and print each
    /// model's agreement with the labels and what it cost. This calls the models and counts against the
    /// token limits; it writes no output table.
    Eval(Box<EvalArgs>),
    /// Manage the result cache of the analysis fields: `prune` lists the entries that no pipeline
    /// references and, with `--delete`, removes the old ones. Nothing is deleted without the flag.
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    Cache {
        #[command(subcommand)]
        command: CacheCommand,
    },
    /// Manage the installation's token ledger (`RUNNEL_TOKEN_LIMIT`): `release` takes back the
    /// reservations of a run that died.
    Ledger {
        #[command(subcommand)]
        command: LedgerCommand,
    },
    /// Give a smart classification its labels: `propose` drafts a taxonomy from a sample, `approve`
    /// turns an edited draft into the approved file, `drift` drafts the next version when the labels stop
    /// covering the items.
    #[command(disable_help_subcommand = true, arg_required_else_help = true)]
    Taxonomy {
        #[command(subcommand)]
        command: TaxonomyCommand,
    },
    /// Generate shell completions (`bash`, `zsh`, `fish`).
    Completions {
        /// Target shell (`bash`, `zsh`, `fish`).
        #[arg(value_name = "SHELL")]
        shell: String,
    },
    /// Print help for a command, or emit the command tree as JSON.
    Help {
        /// Command path to describe, e.g. `taxonomy propose`.
        #[arg(value_name = "COMMAND")]
        path: Vec<String>,
    },
}

/// Effect and document annotations for every visible leaf command of `runnel-enrich`.
const COMMAND_ANNOTATIONS: &[runnel_runtime::help::CommandAnnotation] = {
    use runnel_runtime::help::{CommandAnnotation as Ann, Effect, Reach};
    &[
        Ann {
            path: &["run"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Spends,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Model],
            unavailable_feature: None,
        },
        Ann {
            path: &["plan"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[],
            reaches: &[Reach::Destination],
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
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["eval"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Spends,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Model],
            unavailable_feature: None,
        },
        Ann {
            path: &["cache", "prune"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::None,
            effect_flags: &[("--delete", Effect::Deletes)],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["ledger", "release"],
            takes_documents: &[],
            effect: Effect::ChangesState,
            effect_flags: &[],
            reaches: &[],
            unavailable_feature: None,
        },
        Ann {
            path: &["taxonomy", "propose"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Spends,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Model],
            unavailable_feature: None,
        },
        Ann {
            path: &["taxonomy", "approve"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::WritesFiles,
            effect_flags: &[],
            reaches: &[Reach::Destination],
            unavailable_feature: None,
        },
        Ann {
            path: &["taxonomy", "drift"],
            takes_documents: &["pipeline:reads"],
            effect: Effect::Spends,
            effect_flags: &[],
            reaches: &[Reach::Destination, Reach::Model],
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

/// The telemetry of every visible leaf command of `runnel-enrich`, by its path, beside
/// [`COMMAND_ANNOTATIONS`]. An observed command is the span `enrich.` and its path with dots and `_`
/// for `-`; `run`, `plan` and `eval` keep the spans of their own, and `completions` and `help` only
/// print. The table test checks that every visible leaf has exactly one entry.
const COMMAND_TELEMETRY: &runnel_runtime::telemetry::CommandTable = &[
    (&["run"], CommandTelemetry::Own),
    (&["plan"], CommandTelemetry::Own),
    (&["status"], observed("enrich.status")),
    (
        &["validate"],
        CommandTelemetry::Observed {
            operation: "enrich.validate",
            start_failure_class: "validation",
        },
    ),
    (&["describe"], observed("enrich.describe")),
    (&["eval"], CommandTelemetry::Own),
    (&["cache", "prune"], observed("enrich.cache.prune")),
    (&["ledger", "release"], observed("enrich.ledger.release")),
    (
        &["taxonomy", "propose"],
        observed("enrich.taxonomy.propose"),
    ),
    (
        &["taxonomy", "approve"],
        observed("enrich.taxonomy.approve"),
    ),
    (&["taxonomy", "drift"], observed("enrich.taxonomy.drift")),
    (&["completions"], CommandTelemetry::Skipped),
    (&["help"], CommandTelemetry::Skipped),
];

fn main() -> ExitCode {
    // Before any other effect, so a panic anywhere writes its `runnel_panic` line.
    panic_hook::install();
    if std::env::args_os().skip(1).eq(["--version", "--json"]) {
        println!(
            "{}",
            serde_json::json!({
                "product": env!("CARGO_BIN_NAME"),
                "version": env!("CARGO_PKG_VERSION"),
            })
        );
        return ExitCode::SUCCESS;
    }
    let cli = match runnel_runtime::exit::parse_cli_with_help::<Cli>() {
        Ok(cli) => cli,
        Err(code) => return code,
    };
    // Before any other effect: an invalid level refuses the command with exit code 2.
    let level = match log::resolve_level(
        cli.log_level.as_deref(),
        std::env::var("RUNNEL_ENRICH_LOG_LEVEL").ok().as_deref(),
    ) {
        Ok(level) => level,
        Err(()) => {
            eprintln!("{}", log::INVALID_LEVEL_CODE);
            return ExitCode::from(EXIT_NOT_STARTED);
        }
    };
    log::set_level(
        if (cli.quiet || std::env::var("RUNNEL_ENRICH_QUIET").ok().as_deref() == Some("1"))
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
/// `run`, `plan` and `eval` open their own spans here.
fn dispatch(cli: Cli) -> ExitCode {
    match cli.command {
        Command::Run(args) => runnel_runtime::telemetry::command("enrich.run", || run(&args)),
        Command::Plan(args) => runnel_runtime::telemetry::command("enrich.plan", || plan(&args)),
        Command::Eval(args) => runnel_runtime::telemetry::command("enrich.eval", || eval(&args)),
        Command::Status(args) => status(&args),
        Command::Validate(args) => validate(&args),
        Command::Describe(args) => describe(&args),
        Command::Taxonomy { command } => taxonomy(&command),
        Command::Cache { command } => cache(&command),
        Command::Ledger { command } => ledger(&command),
        Command::Completions { shell } => {
            let subcommands = runnel_runtime::help::top_level_subcommands(&Cli::command());
            let names: Vec<&str> = subcommands.iter().map(String::as_str).collect();
            runnel_runtime::exit::print_shell_completions("runnel-enrich", &shell, &names)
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
    fn u14_t24_enrich_help_tree_has_no_drift() {
        verify_tree(&Cli::command(), COMMAND_ANNOTATIONS)
            .unwrap_or_else(|errors| panic!("runnel-enrich help drifted:\n{}", errors.join("\n")));
    }
}
