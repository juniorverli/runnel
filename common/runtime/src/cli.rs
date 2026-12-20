//! The start of every executable's `main`, written once: reading the arguments, refusing a removed
//! flag with its replacement, settling the log level, answering `--version --json`, starting the
//! process telemetry and wrapping the command a table observes.
//!
//! `runnel`, `runnel-ops`, `runnel-transform` and `runnel-enrich` call these functions in this
//! order, and keep in `main` only what differs between them: their `Cli`, their help annotations,
//! their command telemetry table and their dispatch. The order is part of the contract: a usage
//! refusal and an invalid level end the process with exit code 2 before any other effect.
use std::ffi::OsString;
use std::process::ExitCode;

use clap::Parser;
use runnel_core::product::env;

use crate::exit::{EXIT_NOT_STARTED, EXIT_USAGE, format_cli_error};
use crate::log;
use crate::telemetry::{
    CommandTable, CommandTelemetry, ProcessTelemetry, invoked_path, observed_command, telemetry_of,
};

/// Why a removed flag was removed: the pipeline id is the Pipeline document's.
pub const REASON_PIPELINE_ID: &str = "the pipeline id is read from the Pipeline document";
/// Why a removed flag was removed: the DuckDB path is the Pipeline document's.
pub const REASON_DUCKDB_PATH: &str = "the DuckDB path is read from the Pipeline document";
/// Why a removed flag was removed: the Pipeline document determines the control store.
pub const REASON_CONTROL_STORE: &str = "the control store is determined by the Pipeline document";

/// A flag that an earlier release of one command had and that `--pipeline` replaced.
pub struct RemovedFlag {
    /// The command it was removed from: its subcommand names, outermost first. A flag given to a
    /// command below this path matches too.
    pub path: &'static [&'static str],
    /// The flag, with its two leading hyphens.
    pub flag: &'static str,
    /// Why it was removed, in a phrase that follows "pass `--pipeline`".
    pub reason: &'static str,
}

/// The names of the two variables that settle the level of the structured events on stderr:
/// the level itself and the switch that lowers it to `error`.
pub struct LogEnvironment {
    /// The variable that names the level.
    pub level: &'static str,
    /// The variable that, set to `1`, lowers the level to `error`.
    pub quiet: &'static str,
}

/// The variables of `runnel` and `runnel-ops`.
pub const RUNTIME_LOG: LogEnvironment = LogEnvironment {
    level: env::LOG_LEVEL,
    quiet: env::QUIET,
};
/// The variables of `runnel-transform`.
pub const TRANSFORM_LOG: LogEnvironment = LogEnvironment {
    level: env::TRANSFORM_LOG_LEVEL,
    quiet: env::TRANSFORM_QUIET,
};
/// The variables of `runnel-enrich`.
pub const ENRICH_LOG: LogEnvironment = LogEnvironment {
    level: env::ENRICH_LOG_LEVEL,
    quiet: env::ENRICH_QUIET,
};

/// Extract up to two leading subcommand names from `args`, skipping global flags before them.
pub fn command_path_from_args(args: impl IntoIterator<Item = String>) -> Vec<String> {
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

/// If `error` is a flag of `removed` that the command in `args` was given, a diagnostic that names
/// the flag, its replacement (`--pipeline`) and the command's help path under `binary`.
pub fn removed_flag_diagnostic(
    error: &clap::Error,
    binary: &str,
    removed: &[RemovedFlag],
    args: impl IntoIterator<Item = String>,
) -> Option<String> {
    if error.kind() != clap::error::ErrorKind::UnknownArgument {
        return None;
    }
    let raw = match error.get(clap::error::ContextKind::InvalidArg)? {
        clap::error::ContextValue::String(value) => value.as_str(),
        _ => return None,
    };
    let flag = raw.split('=').next().unwrap_or(raw);
    let path = command_path_from_args(args);
    let entry = removed.iter().find(|entry| {
        entry.flag == flag
            && path.len() >= entry.path.len()
            && entry.path.iter().zip(&path).all(|(a, b)| *a == b.as_str())
    })?;
    Some(format!(
        "error: `{flag}` was removed; pass `--pipeline` ({}). See `{binary} {} --help`.",
        entry.reason,
        entry.path.join(" ")
    ))
}

/// Parse the process's arguments as `C`. A refusal is `Err` with the exit code of
/// [`format_cli_error`], and its text names `<binary> help <path>`; a flag of `removed` is
/// refused with its replacement and exit code 64.
pub fn parse_cli<C: Parser>(removed: &[RemovedFlag]) -> Result<C, ExitCode> {
    let args: Vec<OsString> = std::env::args_os().collect();
    C::try_parse_from(&args).map_err(|error| {
        let command = C::command();
        if let Some(diagnostic) =
            removed_flag_diagnostic(&error, command.get_name(), removed, std::env::args())
        {
            eprintln!("{diagnostic}");
            return ExitCode::from(EXIT_USAGE);
        }
        let (code, to_stderr, text) = format_cli_error(&command, &args, &error);
        if to_stderr {
            eprint!("{text}");
        } else {
            print!("{text}");
        }
        ExitCode::from(code)
    })
}

/// The answer to `<binary> --version --json` (`product` and `version`, which the companions
/// verify), when that is exactly what the process was asked; `None` for any other arguments.
pub fn answer_version_json(binary: &str, version: &str) -> Option<ExitCode> {
    if std::env::args_os().skip(1).eq(["--version", "--json"]) {
        println!(
            "{}",
            serde_json::json!({
                "product": binary,
                "version": version,
            })
        );
        return Some(ExitCode::SUCCESS);
    }
    None
}

/// Settle the level of the structured events on stderr from `--log-level`, `--quiet` and the
/// variables of `environment`, and send the run index warnings through the same filter. An invalid
/// level prints `RNL-LOG-LEVEL-INVALID` and is `Err` with exit code 2. `--quiet` and the quiet
/// variable lower the level to `error` unless `--log-level` named one.
pub fn start_logging(
    environment: &LogEnvironment,
    flag: Option<&str>,
    quiet: bool,
) -> Result<(), ExitCode> {
    let level = match log::resolve_level(flag, std::env::var(environment.level).ok().as_deref()) {
        Ok(level) => level,
        Err(()) => {
            eprintln!("{}", log::INVALID_LEVEL_CODE);
            return Err(ExitCode::from(EXIT_NOT_STARTED));
        }
    };
    let lowered =
        (quiet || std::env::var(environment.quiet).ok().as_deref() == Some("1")) && flag.is_none();
    log::set_level(if lowered {
        log::resolve_level(Some("error"), None).unwrap_or(level)
    } else {
        level
    });
    runnel_core::commit::set_run_index_warning_sink(log::emit);
    Ok(())
}

/// Start the shared telemetry providers of the process named `service`, once. Hold the result in
/// `main` until the process ends: dropping it flushes the exporters. With no OTLP endpoint
/// nothing starts.
pub fn start_telemetry(service: &'static str, version: &'static str) -> ProcessTelemetry {
    ProcessTelemetry::from_environment(service, version)
}

/// The telemetry that `table` names for the command the process's arguments select; `None` for
/// arguments that select no command of the table (a command that moved, or arguments that did not
/// parse).
pub fn command_telemetry(
    command: clap::Command,
    table: &CommandTable,
) -> Option<&CommandTelemetry> {
    let args: Vec<OsString> = std::env::args_os().collect();
    telemetry_of(table, &invoked_path(command, &args))
}

/// Run the command inside the span, count and finish event of `telemetry` when it is
/// `Observed`; run it as it is for every other kind, which has its own telemetry or none.
pub fn run_observed(
    telemetry: Option<&CommandTelemetry>,
    run: impl FnOnce() -> ExitCode,
) -> ExitCode {
    if let Some(&CommandTelemetry::Observed {
        operation,
        start_failure_class,
    }) = telemetry
    {
        return observed_command(operation, start_failure_class, run);
    }
    run()
}

#[cfg(test)]
#[path = "../tests/unit/cli/tests.rs"]
mod tests;
