//! The telemetry table of `runnel-transform`: every visible command is covered once, by the
//! wrapper, by its own span, or by none, and the wrapper names the command it observes.
use std::ffi::OsString;

use clap::CommandFactory;
use runnel_runtime::telemetry::{
    CommandTelemetry, invoked_path, paths_where, telemetry_of, verify_table,
};

use crate::{COMMAND_ANNOTATIONS, COMMAND_TELEMETRY, Cli};

fn selected(words: &[&str]) -> Option<&'static CommandTelemetry> {
    let args: Vec<OsString> = words.iter().map(OsString::from).collect();
    telemetry_of(COMMAND_TELEMETRY, &invoked_path(Cli::command(), &args))
}

#[test]
fn every_visible_command_has_exactly_one_telemetry_entry() {
    verify_table("transform", COMMAND_ANNOTATIONS, COMMAND_TELEMETRY).unwrap_or_else(|errors| {
        panic!("runnel-transform telemetry drifted:\n{}", errors.join("\n"))
    });
}

#[test]
fn only_run_and_serve_keep_their_own_span_and_two_commands_only_print() {
    assert_eq!(
        paths_where(COMMAND_TELEMETRY, |telemetry| *telemetry
            == CommandTelemetry::Own),
        ["run", "serve"]
    );
    assert_eq!(
        paths_where(COMMAND_TELEMETRY, |telemetry| *telemetry
            == CommandTelemetry::Skipped),
        ["completions", "help"]
    );
    assert_eq!(
        paths_where(COMMAND_TELEMETRY, |telemetry| matches!(
            telemetry,
            CommandTelemetry::Observed { .. }
        )),
        ["describe", "develop", "validate"]
    );
}

#[test]
fn the_wrapper_observes_the_command_clap_selects() {
    assert_eq!(
        selected(&[
            "runnel-transform",
            "develop",
            "--input",
            "in.parquet",
            "--sql",
            "q.sql"
        ]),
        Some(&CommandTelemetry::Observed {
            operation: "transform.develop",
            start_failure_class: "other",
        })
    );
    assert_eq!(
        selected(&[
            "runnel-transform",
            "--json",
            "validate",
            "--pipeline",
            "p.yaml"
        ]),
        Some(&CommandTelemetry::Observed {
            operation: "transform.validate",
            start_failure_class: "validation",
        })
    );
    assert_eq!(
        selected(&["runnel-transform", "run", "--pipeline", "p.yaml"]),
        Some(&CommandTelemetry::Own)
    );
    assert_eq!(selected(&["runnel-transform", "no-such-command"]), None);
}

#[test]
fn an_observed_command_does_not_open_a_span_of_its_own() {
    // The wrapper counts the command once; a second span or count in the command would double it.
    for (name, text) in [
        ("develop", include_str!("../../src/develop.rs")),
        ("validate", include_str!("../../src/validate.rs")),
        ("describe", include_str!("../../src/describe.rs")),
    ] {
        assert!(
            !text.contains("telemetry::command") && !text.contains("Operation::start"),
            "{name} opens a span beside the wrapper"
        );
    }
    // `run` and `serve` keep theirs, in the dispatch.
    let main = include_str!("../../src/main.rs");
    assert!(main.contains("telemetry::command(\"transform.run\""));
    assert!(main.contains("telemetry::command(\"transform.serve\""));
}
