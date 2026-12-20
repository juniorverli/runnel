//! The telemetry table of `runnel-enrich`: every visible command is covered once, by the wrapper,
//! by its own span, or by none, and the wrapper names the command it observes.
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

fn observed_as(operation: &'static str, start_failure_class: &'static str) -> CommandTelemetry {
    CommandTelemetry::Observed {
        operation,
        start_failure_class,
    }
}

#[test]
fn every_visible_command_has_exactly_one_telemetry_entry() {
    verify_table("enrich", COMMAND_ANNOTATIONS, COMMAND_TELEMETRY)
        .unwrap_or_else(|errors| panic!("runnel-enrich telemetry drifted:\n{}", errors.join("\n")));
}

#[test]
fn only_run_plan_and_eval_keep_their_own_span_and_two_commands_only_print() {
    assert_eq!(
        paths_where(COMMAND_TELEMETRY, |telemetry| *telemetry
            == CommandTelemetry::Own),
        ["eval", "plan", "run"]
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
        [
            "cache prune",
            "describe",
            "ledger release",
            "status",
            "taxonomy approve",
            "taxonomy drift",
            "taxonomy propose",
            "validate"
        ]
    );
}

#[test]
fn the_wrapper_observes_the_command_clap_selects() {
    assert_eq!(
        selected(&[
            "runnel-enrich",
            "--json",
            "validate",
            "--pipeline",
            "p.yaml"
        ]),
        Some(&observed_as("enrich.validate", "validation"))
    );
    assert_eq!(
        selected(&["runnel-enrich", "status", "--pipeline", "p.yaml"]),
        Some(&observed_as("enrich.status", "other"))
    );
    assert_eq!(
        selected(&["runnel-enrich", "cache", "prune", "--pipeline", "p.yaml"]),
        Some(&observed_as("enrich.cache.prune", "other"))
    );
    assert_eq!(
        selected(&["runnel-enrich", "ledger", "release", "--entry", "e1"]),
        Some(&observed_as("enrich.ledger.release", "other"))
    );
    assert_eq!(
        selected(&["runnel-enrich", "taxonomy", "drift"]),
        Some(&observed_as("enrich.taxonomy.drift", "other"))
    );
    assert_eq!(
        selected(&[
            "runnel-enrich",
            "taxonomy",
            "approve",
            "--draft",
            "d.yaml",
            "--by",
            "me"
        ]),
        Some(&observed_as("enrich.taxonomy.approve", "other"))
    );
    assert_eq!(
        selected(&["runnel-enrich", "eval", "--help"]),
        None,
        "help output is not a command"
    );
    assert_eq!(
        selected(&["runnel-enrich", "plan", "--pipeline", "p.yaml"]),
        Some(&CommandTelemetry::Own)
    );
    assert_eq!(selected(&["runnel-enrich", "no-such-command"]), None);
}

#[test]
fn an_observed_command_does_not_open_a_span_of_its_own() {
    // The wrapper counts the command once; a second span or count in the command would double it.
    for (name, text) in [
        ("status", include_str!("../../src/status.rs")),
        ("validate", include_str!("../../src/validate.rs")),
        ("describe", include_str!("../../src/describe.rs")),
        ("cache_prune", include_str!("../../src/cache_prune.rs")),
        ("ledger", include_str!("../../src/ledger.rs")),
        ("taxonomy", include_str!("../../src/taxonomy.rs")),
    ] {
        assert!(
            !text.contains("telemetry::command") && !text.contains("Operation::start"),
            "{name} opens a span beside the wrapper"
        );
    }
    // `run`, `plan` and `eval` keep theirs, in the dispatch.
    let main = include_str!("../../src/main.rs");
    for operation in ["enrich.run", "enrich.plan", "enrich.eval"] {
        assert!(
            main.contains(&format!("telemetry::command(\"{operation}\"")),
            "{operation}"
        );
    }
}
