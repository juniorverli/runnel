//! The telemetry table of a binary: how each visible command is covered, and how the command a
//! process was asked to run is found in it.
//!
//! A binary keeps one table beside its help annotations (`COMMAND_TELEMETRY`) and a test that every
//! visible command has exactly one entry, so a new command without telemetry fails a test.
use std::ffi::OsString;

/// How a command is covered by telemetry.
#[derive(Debug, PartialEq, Eq)]
pub enum CommandTelemetry {
    /// The dispatch of the binary starts the process telemetry once and observes the command with
    /// [`super::observed_command`]: the span `operation`, one `{service}.commands` count, the finish
    /// event and, on exit code `2`, one start failure of `start_failure_class` unless the command
    /// counted it itself.
    Observed {
        operation: &'static str,
        start_failure_class: &'static str,
    },
    /// The command keeps its own span and counters (a [`super::command`] call or an
    /// [`super::Operation`] of its own); the dispatch leaves it out so it is not counted twice.
    Own,
    /// No span, no counter: the command only prints (`help`, `completions`, `explain`).
    Skipped,
}

/// An observed command whose exit code `2` is counted as the start-failure class `other`.
pub const fn observed(operation: &'static str) -> CommandTelemetry {
    CommandTelemetry::Observed {
        operation,
        start_failure_class: "other",
    }
}

/// One entry per visible leaf command: its path from the binary root and its telemetry.
pub type CommandTable = [(&'static [&'static str], CommandTelemetry)];

/// The span name of the command at `path` of the binary whose spans start with `prefix`: the
/// prefix and the path with dots, and `_` for `-` (`runnel-ops` + `flat-parts` is
/// `runnel-ops.flat_parts`).
pub fn operation_name(prefix: &str, path: &[&str]) -> String {
    format!("{prefix}.{}", path.join(".").replace('-', "_"))
}

/// The subcommand names `args` select in `command`, outermost first, as Clap resolves them (an
/// alias or a global flag before the command does not change it). Empty when the arguments do not
/// parse or name no command.
pub fn invoked_path(command: clap::Command, args: &[OsString]) -> Vec<String> {
    let Ok(matches) = command.try_get_matches_from(args) else {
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

/// The telemetry of the leaf command `path` names in `table`; `None` for a path the table does not
/// list (a hidden stub, or arguments that did not parse).
pub fn telemetry_of<'a>(table: &'a CommandTable, path: &[String]) -> Option<&'a CommandTelemetry> {
    table
        .iter()
        .find(|(leaf, _)| {
            leaf.len() == path.len() && leaf.iter().zip(path).all(|(a, b)| *a == b.as_str())
        })
        .map(|(_, telemetry)| telemetry)
}

/// What is wrong with `table` for the binary whose spans start with `prefix` and whose visible leaf
/// commands `annotations` list: a leaf with no entry, an entry for no leaf, a path listed twice, an
/// observed operation that is not [`operation_name`] of its path, or a start-failure class outside
/// `result::START_FAILURE_CLASSES`. The drift test of each binary calls it, so a command added
/// without a decision about its telemetry fails a test.
pub fn verify_table(
    prefix: &str,
    annotations: &[crate::help::CommandAnnotation],
    table: &CommandTable,
) -> Result<(), Vec<String>> {
    let mut errors = Vec::new();
    for annotation in annotations {
        let entries = table
            .iter()
            .filter(|(path, _)| *path == annotation.path)
            .count();
        match entries {
            1 => {}
            0 => errors.push(format!(
                "`{}` has no telemetry entry",
                annotation.path.join(" ")
            )),
            _ => errors.push(format!(
                "`{}` has {entries} telemetry entries",
                annotation.path.join(" ")
            )),
        }
    }
    for (path, telemetry) in table {
        if !annotations
            .iter()
            .any(|annotation| annotation.path == *path)
        {
            errors.push(format!(
                "telemetry entry `{}` is no visible command",
                path.join(" ")
            ));
        }
        if let CommandTelemetry::Observed {
            operation,
            start_failure_class,
        } = telemetry
        {
            let expected = operation_name(prefix, path);
            if *operation != expected {
                errors.push(format!(
                    "`{}` is observed as `{operation}`, not `{expected}`",
                    path.join(" ")
                ));
            }
            if !crate::result::START_FAILURE_CLASSES.contains(start_failure_class) {
                errors.push(format!(
                    "`{}` counts its start failures as `{start_failure_class}`, which is no class",
                    path.join(" ")
                ));
            }
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors)
    }
}

/// The paths of the commands of `table` that `wanted` selects, joined with spaces and sorted.
pub fn paths_where(
    table: &CommandTable,
    wanted: impl Fn(&CommandTelemetry) -> bool,
) -> Vec<String> {
    let mut found: Vec<String> = table
        .iter()
        .filter(|(_, telemetry)| wanted(telemetry))
        .map(|(path, _)| path.join(" "))
        .collect();
    found.sort();
    found
}

#[cfg(test)]
#[path = "../../tests/unit/telemetry/table.rs"]
mod tests;
