//! The telemetry table of `runnel`: every visible command is covered once, by the wrapper, by its
//! own telemetry, or by none, and the wrapper names the command it observes.
use std::ffi::OsString;

use runnel_runtime::result::START_FAILURE_CLASSES;

use crate::{COMMAND_ANNOTATIONS, COMMAND_TELEMETRY, CommandTelemetry, invoked_path, telemetry_of};

fn args(words: &[&str]) -> Vec<OsString> {
    words.iter().map(OsString::from).collect()
}

fn leaves(wanted: impl Fn(&CommandTelemetry) -> bool) -> Vec<String> {
    let mut found: Vec<String> = COMMAND_TELEMETRY
        .iter()
        .filter(|(_, telemetry)| wanted(telemetry))
        .map(|(path, _)| path.join(" "))
        .collect();
    found.sort();
    found
}

#[test]
fn every_visible_command_has_exactly_one_telemetry_entry() {
    let mut annotated: Vec<String> = COMMAND_ANNOTATIONS
        .iter()
        .map(|annotation| annotation.path.join(" "))
        .collect();
    annotated.sort();
    let mut covered: Vec<String> = COMMAND_TELEMETRY
        .iter()
        .map(|(path, _)| path.join(" "))
        .collect();
    covered.sort();
    assert_eq!(covered, annotated);
}

#[test]
fn an_observed_command_is_named_by_its_path_with_a_closed_class() {
    for (path, telemetry) in COMMAND_TELEMETRY {
        if let CommandTelemetry::Observed {
            operation,
            start_failure_class,
        } = telemetry
        {
            let expected = format!("runnel.{}", path.join(".").replace('-', "_"));
            assert_eq!(*operation, expected);
            assert!(
                START_FAILURE_CLASSES.contains(start_failure_class),
                "{operation}: {start_failure_class}"
            );
        }
    }
}

#[test]
fn only_the_commands_with_their_own_telemetry_or_none_are_left_out() {
    assert_eq!(
        leaves(|telemetry| *telemetry == CommandTelemetry::Own),
        ["run", "serve", "source pull"]
    );
    assert_eq!(
        leaves(|telemetry| *telemetry == CommandTelemetry::Skipped),
        ["completions", "explain", "help"]
    );
    // Every other visible leaf is observed: all but the three own and the three skipped.
    let observed = leaves(|telemetry| matches!(telemetry, CommandTelemetry::Observed { .. }));
    assert_eq!(observed.len(), COMMAND_ANNOTATIONS.len() - 6);
}

#[test]
fn a_command_with_its_own_telemetry_is_not_started_a_second_time() {
    // `repair` used to start the process telemetry and a span of its own; the wrapper does both
    // now, so a second start would count every repair twice.
    let repair = include_str!("../../src/commands/repair.rs");
    assert!(!repair.contains("ProcessTelemetry"));
    assert!(!repair.contains("telemetry::command"));
    // `source pull` keeps its own, and the wrapper leaves it out.
    let source = include_str!("../../src/commands/source.rs");
    assert!(source.contains("ProcessTelemetry::from_environment"));
    assert_eq!(
        telemetry_of(&["source".to_owned(), "pull".to_owned()]),
        Some(&CommandTelemetry::Own)
    );
    // No other command module starts the providers.
    for (name, text) in [
        ("inspect", include_str!("../../src/commands/inspect.rs")),
        ("status", include_str!("../../src/commands/status.rs")),
        (
            "state_show",
            include_str!("../../src/commands/state_show.rs"),
        ),
        ("validate", include_str!("../../src/commands/validate.rs")),
        ("discover", include_str!("../../src/commands/discover.rs")),
        ("read", include_str!("../../src/commands/read.rs")),
    ] {
        assert!(
            !text.contains("ProcessTelemetry") && !text.contains("telemetry::command"),
            "{name} starts its own telemetry beside the wrapper"
        );
    }
}

#[test]
fn the_invoked_command_is_the_one_clap_selects() {
    let path = |words: &[&str]| invoked_path(&args(words));
    assert_eq!(path(&["runnel", "validate"]), ["validate"]);
    assert_eq!(
        path(&["runnel", "--json", "validate", "--pipeline", "p.yaml"]),
        ["validate"]
    );
    assert_eq!(
        path(&["runnel", "state", "show", "--pipeline", "p.yaml"]),
        ["state", "show"]
    );
    assert_eq!(path(&["runnel", "repair", "list"]), ["repair", "list"]);
    assert_eq!(path(&["runnel", "history", "--anything"]), ["history"]);
    assert!(path(&["runnel", "no-such-command"]).is_empty());

    let named = |words: &[&str]| telemetry_of(&invoked_path(&args(words)));
    assert_eq!(
        named(&["runnel", "validate"]),
        Some(&CommandTelemetry::Observed {
            operation: "runnel.validate",
            start_failure_class: "validation",
        })
    );
    assert_eq!(
        named(&["runnel", "state", "show", "--pipeline", "p.yaml"]),
        Some(&CommandTelemetry::Observed {
            operation: "runnel.state.show",
            start_failure_class: "other",
        })
    );
    // A command that moved has no entry and keeps only the log export.
    assert_eq!(named(&["runnel", "history", "--anything"]), None);
    assert_eq!(
        named(&["runnel", "source", "pull", "pokeapi"]),
        Some(&CommandTelemetry::Own)
    );
}
