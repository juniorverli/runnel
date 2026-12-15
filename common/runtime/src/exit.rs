//! The exit code a command hands back to `main`, plus the documented process exit codes for
//! runs. Commands return it instead of ending the process themselves, so the process ends in one
//! place.
use std::ffi::OsString;
use std::process::ExitCode;

/// Successful command.
pub const EXIT_SUCCESS: u8 = 0;
/// An unsuccessful non-run operation or a negative operator result.
pub const EXIT_FAILURE: u8 = 1;
/// A command refused before it could start.
pub const EXIT_NOT_STARTED: u8 = 2;
/// Exit code for a run that started and then failed.
pub const EXIT_RUN_FAILED: u8 = 3;
/// Exit code for a run that was cancelled.
pub const EXIT_RUN_CANCELLED: u8 = 4;
/// Exit code for a run that was refused because another run holds the pipeline: nothing started,
/// so the caller retries later with the same idempotency key. The value is `EX_TEMPFAIL` of the
/// BSD `sysexits.h` convention.
pub const EXIT_RETRY_LATER: u8 = 75;
/// The failure code of a run refused because another run holds the pipeline.
pub const PIPELINE_ACTIVE: &str = "pipeline_active";

/// Invalid command-line syntax or arguments.
pub const EXIT_USAGE: u8 = 64;

/// Parse a binary's arguments using the shared usage status and Clap's diagnostics.
pub fn parse_cli<C: clap::Parser>() -> Result<C, ExitCode> {
    C::try_parse().map_err(|error| {
        let code = cli_diagnostic_code(&error);
        let _ = error.print();
        if let Some(note) = removed_flag_hint(&error) {
            eprintln!("{note}");
        }
        ExitCode::from(code)
    })
}

/// Parse a binary's arguments and rewrite usage refusals to name `<binary> help <path>`.
///
/// Use this in binaries that expose the `help` subcommand wired through `runnel_runtime::help`.
pub fn parse_cli_with_help<C: clap::Parser>() -> Result<C, ExitCode> {
    let args: Vec<OsString> = std::env::args_os().collect();
    parse_cli_from_with_help::<C>(&args)
}

/// Parse `args` using `C` and format usage refusals with `<binary> help <path>`.
pub fn parse_cli_from_with_help<C: clap::Parser>(args: &[OsString]) -> Result<C, ExitCode> {
    C::try_parse_from(args).map_err(|error| {
        let cmd = C::command();
        let (code, to_stderr, text) = format_cli_error(&cmd, args, &error);
        if to_stderr {
            eprint!("{text}");
        } else {
            print!("{text}");
        }
        ExitCode::from(code)
    })
}

/// Format the help invocation string for `binary` and `path`, e.g. `"runnel help destination check"`.
pub fn format_help_command(binary: &str, path: &[String]) -> String {
    if path.is_empty() {
        format!("{binary} help")
    } else {
        format!("{binary} help {}", path.join(" "))
    }
}

/// Format a Clap error so usage refusals end with `Run '<binary> help <path>' for its arguments.`
/// (or emit a JSON object with `"help": [...]` on stderr when `--json` was requested).
///
/// Returns `(exit_code, write_to_stderr, rendered_text)`.
pub fn format_cli_error(
    cmd: &clap::Command,
    args: &[OsString],
    error: &clap::Error,
) -> (u8, bool, String) {
    let code = cli_diagnostic_code(error);
    if !error.use_stderr() {
        return (code, false, error.to_string());
    }

    let mut built = cmd.clone();
    built.build();
    let binary = built.get_name();
    let (path, saw_json) = inspect_argv(&built, args);
    let help_cmd = format_help_command(binary, &path);
    let hint = format!("Run '{help_cmd}' for its arguments.");

    let raw = error.to_string();
    let with_note = match removed_flag_hint(error) {
        Some(note) => insert_removed_flag_note(&raw, &note),
        None => raw,
    };
    let rewritten = rewrite_try_help(&with_note, &hint);

    if saw_json && supports_json_flag(&built, &path) {
        let payload = serde_json::json!({
            "error": "usage",
            "message": rewritten.trim_end(),
            "help": path,
            "help_command": help_cmd,
        });
        return (code, true, format!("{payload}\n"));
    }

    (code, true, rewritten)
}

fn rewrite_try_help(rendered: &str, hint: &str) -> String {
    const CLAP_HINT: &str = "For more information, try '--help'.";
    if rendered.contains(CLAP_HINT) {
        rendered.replace(CLAP_HINT, hint)
    } else {
        let trimmed = rendered.trim_end_matches('\n');
        format!("{trimmed}\n\n{hint}\n")
    }
}

fn removed_flag_hint(error: &clap::Error) -> Option<String> {
    if error.kind() != clap::error::ErrorKind::UnknownArgument {
        return None;
    }
    let invalid = error.get(clap::error::ContextKind::InvalidArg)?.to_string();
    let flag = invalid.split('=').next().unwrap_or(&invalid);
    let key = crate::limits::REMOVED_LIMIT_FLAGS
        .iter()
        .chain(crate::resources::REMOVED_RESOURCE_FLAGS.iter())
        .find_map(|(removed, key)| (*removed == flag).then_some(*key))?;
    Some(format!("Set '{key}' in the Pipeline document instead."))
}

fn insert_removed_flag_note(rendered: &str, note: &str) -> String {
    const CLAP_HINT: &str = "For more information, try '--help'.";
    if rendered.contains(CLAP_HINT) {
        rendered.replace(CLAP_HINT, &format!("{note}\n\n{CLAP_HINT}"))
    } else {
        let trimmed = rendered.trim_end_matches('\n');
        format!("{trimmed}\n\n{note}\n")
    }
}

fn inspect_argv(root: &clap::Command, args: &[OsString]) -> (Vec<String>, bool) {
    let mut current = root;
    let mut path = Vec::new();
    let mut saw_json = false;
    let mut i = 1;
    let mut matching_subcommands = true;

    while i < args.len() {
        let Some(token) = args[i].to_str() else {
            matching_subcommands = false;
            i += 1;
            continue;
        };
        if token == "--" {
            break;
        }
        if token == "--json" {
            saw_json = true;
            i += 1;
            continue;
        }
        if let Some(long_part) = token.strip_prefix("--") {
            if long_part.contains('=') {
                i += 1;
            } else if long_takes_value(root, current, long_part) {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if token.starts_with('-') && token.len() > 1 {
            if token.len() == 2
                && let Some(short_ch) = token.chars().nth(1)
                && short_takes_value(root, current, short_ch)
            {
                i += 2;
            } else {
                i += 1;
            }
            continue;
        }
        if matching_subcommands
            && let Some(sub) = current
                .get_subcommands()
                .filter(|sub| !sub.is_hide_set())
                .find(|sub| sub.get_name() == token || sub.get_all_aliases().any(|a| a == token))
        {
            path.push(sub.get_name().to_owned());
            current = sub;
        } else {
            matching_subcommands = false;
        }
        i += 1;
    }

    (path, saw_json)
}

fn long_takes_value(root: &clap::Command, current: &clap::Command, name: &str) -> bool {
    let matches_long = |arg: &clap::Arg| {
        arg.get_long() == Some(name)
            || arg
                .get_all_aliases()
                .is_some_and(|aliases| aliases.contains(&name))
    };
    current
        .get_arguments()
        .find(|arg| matches_long(arg))
        .or_else(|| {
            root.get_arguments()
                .find(|arg| arg.is_global_set() && matches_long(arg))
        })
        .is_some_and(|arg| arg.get_action().takes_values())
}

fn short_takes_value(root: &clap::Command, current: &clap::Command, ch: char) -> bool {
    let matches_short = |arg: &clap::Arg| arg.get_short() == Some(ch);
    current
        .get_arguments()
        .find(|arg| matches_short(arg))
        .or_else(|| {
            root.get_arguments()
                .find(|arg| arg.is_global_set() && matches_short(arg))
        })
        .is_some_and(|arg| arg.get_action().takes_values())
}

fn supports_json_flag(root: &clap::Command, path: &[String]) -> bool {
    if root
        .get_arguments()
        .any(|arg| arg.is_global_set() && arg.get_long() == Some("json"))
    {
        return true;
    }
    let mut current = root;
    for segment in path {
        let Some(next) = current.find_subcommand(segment) else {
            return false;
        };
        current = next;
    }
    current
        .get_arguments()
        .any(|arg| arg.get_long() == Some("json"))
}

fn cli_diagnostic_code(error: &clap::Error) -> u8 {
    if error.use_stderr() {
        EXIT_USAGE
    } else {
        EXIT_SUCCESS
    }
}

/// Diagnostic code for a command compiled out of this build.
pub const COMMAND_NOT_COMPILED: &str = "RNL-COMMAND-NOT-COMPILED";

/// Refuse a command that exists in the CLI design but was compiled out of this build, naming the
/// required Cargo feature and returning exit code 2 (`EXIT_NOT_STARTED`).
pub fn command_not_compiled(binary: &str, command: &str, feature: &str, json: bool) -> ExitCode {
    let message = format!(
        "{COMMAND_NOT_COMPILED}: `{binary} {command}` is not compiled into this build; rebuild with `--features {feature}`."
    );
    if json {
        eprintln!(
            "{}",
            serde_json::json!({
                "code": COMMAND_NOT_COMPILED,
                "binary": binary,
                "command": command,
                "feature": feature,
                "message": message,
            })
        );
    } else {
        eprintln!("{message}");
    }
    ExitCode::from(EXIT_NOT_STARTED)
}

/// Process exit code for a terminal run state, `None` when it did not fail.
pub fn failed_exit_code(terminal_state: &str) -> Option<u8> {
    match terminal_state {
        "failed" => Some(EXIT_RUN_FAILED),
        "cancelled" => Some(EXIT_RUN_CANCELLED),
        _ => None,
    }
}

/// Process exit code of a run that failed before or while it ran: `75` when another run holds the
/// pipeline (`error_code` is `pipeline_active`), otherwise the code of its terminal state, and `3`
/// when that names none.
pub fn run_failure_exit_code(terminal_state: &str, error_code: Option<&str>) -> u8 {
    if error_code == Some(PIPELINE_ACTIVE) {
        return EXIT_RETRY_LATER;
    }
    failed_exit_code(terminal_state).unwrap_or(EXIT_RUN_FAILED)
}

/// Print shell completions for `bin_name` (`bash`, `zsh`, or `fish`) to stdout.
pub fn print_shell_completions(bin_name: &str, shell: &str, subcommands: &[&str]) -> ExitCode {
    let cmds = subcommands.join(" ");
    match shell {
        "bash" => {
            println!(
                "complete -W \"{cmds} --help --version --json --quiet --log-level\" {bin_name}"
            );
            ExitCode::from(EXIT_SUCCESS)
        }
        "zsh" => {
            println!("#compdef {bin_name}\n_arguments '*:command:({cmds})'");
            ExitCode::from(EXIT_SUCCESS)
        }
        "fish" => {
            for cmd in subcommands {
                println!("complete -c {bin_name} -n '__fish_use_subcommand' -a '{cmd}'");
            }
            ExitCode::from(EXIT_SUCCESS)
        }
        other => {
            eprintln!("unsupported shell '{other}'; expected bash, zsh, or fish");
            ExitCode::from(EXIT_USAGE)
        }
    }
}

/// A failed command: the code `main` returns, after the command printed its message.
#[derive(Debug)]
pub struct Exit(pub ExitCode);

impl Exit {
    pub fn code(code: u8) -> Self {
        Self(ExitCode::from(code))
    }
}

/// Project a commit error for an operator command. A compiled-out destination uses the same
/// refusal whether it was named by the Pipeline or found in the stored history.
pub fn operator_commit_error(error: &runnel_core::commit::CommitError) -> &'static str {
    match error {
        runnel_core::commit::CommitError::AdapterNotCompiled(_) => "RNL-TYPE-NOT-COMPILED",
        _ => runnel_core::commit::safe_commit_error(error),
    }
}

#[cfg(test)]
#[path = "../tests/unit/exit/tests.rs"]
mod tests;
