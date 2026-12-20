//! The telemetry table of `runnel-ops`: every visible command is covered once, by the wrapper, by
//! its own span, or by none, and the wrapper names the command it observes.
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

fn observed_as(operation: &'static str) -> CommandTelemetry {
    CommandTelemetry::Observed {
        operation,
        start_failure_class: "other",
    }
}

#[test]
fn every_visible_command_has_exactly_one_telemetry_entry() {
    verify_table("runnel-ops", COMMAND_ANNOTATIONS, COMMAND_TELEMETRY)
        .unwrap_or_else(|errors| panic!("runnel-ops telemetry drifted:\n{}", errors.join("\n")));
}

#[test]
fn the_commands_that_had_a_span_keep_it_and_three_are_newly_observed() {
    assert_eq!(
        paths_where(COMMAND_TELEMETRY, |telemetry| *telemetry
            == CommandTelemetry::Own),
        [
            "export",
            "gc",
            "history audit",
            "history index",
            "migrate",
            "repartition apply",
            "repartition plan"
        ]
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
        ["attachments inventory", "attachments sync", "flat-parts"]
    );
}

#[test]
fn the_wrapper_observes_the_command_clap_selects() {
    assert_eq!(
        selected(&[
            "runnel-ops",
            "--json",
            "attachments",
            "inventory",
            "--pipeline",
            "p.yaml",
            "--stream",
            "s",
            "--pointer-generation",
            "1",
            "--descriptor",
            "d.json",
            "--format",
            "parquet"
        ]),
        Some(&observed_as("runnel-ops.attachments.inventory"))
    );
    assert_eq!(
        selected(&["runnel-ops", "flat-parts", "--pipeline", "p.yaml"]),
        Some(&observed_as("runnel-ops.flat_parts"))
    );
    // The commands that had a span are left to it, so they are counted once.
    for words in [
        &["runnel-ops", "gc"][..],
        &["runnel-ops", "migrate", "--pipeline", "p.yaml"],
        &["runnel-ops", "history", "audit", "--pipeline", "p.yaml"],
    ] {
        assert_eq!(selected(words), Some(&CommandTelemetry::Own), "{words:?}");
    }
    assert_eq!(selected(&["runnel-ops", "no-such-command"]), None);
}

#[test]
fn an_observed_command_does_not_open_a_span_of_its_own() {
    // The wrapper counts the command once; a second span or count in the command would double it.
    for (name, text) in [
        (
            "attachments",
            include_str!("../../src/commands/attachments.rs"),
        ),
        (
            "flat_parts",
            include_str!("../../src/commands/flat_parts.rs"),
        ),
    ] {
        assert!(
            !text.contains("telemetry::command") && !text.contains("Operation::start"),
            "{name} opens a span beside the wrapper"
        );
    }
    // The commands that had a span keep it, in the dispatch.
    let main = include_str!("../../src/main.rs");
    for operation in [
        "runnel-ops.export",
        "runnel-ops.gc",
        "runnel-ops.history",
        "runnel-ops.migrate",
        "runnel-ops.repartition",
    ] {
        assert!(
            main.contains(&format!("telemetry::command(\"{operation}\"")),
            "{operation}"
        );
    }
}
