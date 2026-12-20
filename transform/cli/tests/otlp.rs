#![cfg(feature = "otel-otlp")]
#[path = "../../../dev/test-fixtures/src/otlp.rs"]
mod otlp;

use std::process::Command;

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel-transform"));
    otlp::clean_environment(&mut command);
    command.args(["run", "--pipeline", "missing-observability-test.yaml"]);
    command
}

#[test]
fn configured_receiver_gets_all_three_signals() {
    let receiver = otlp::Receiver::start();
    let result = otlp::run(
        command().env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint()),
        b"",
    );
    assert_eq!(result.status.code(), Some(2), "{result:?}");
    receiver.assert_signals("runnel-transform", "transform.run");
}

#[test]
fn no_endpoint_starts_no_export() {
    let result = otlp::without_endpoint(&mut command(), b"");
    assert_eq!(result.status.code(), Some(2), "{result:?}");
}

/// One command of the binary with the receiver as its endpoint.
fn run_command(receiver: &otlp::Receiver, args: &[&str]) -> std::process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel-transform"));
    otlp::clean_environment(&mut command);
    command
        .args(args)
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint());
    otlp::run(&mut command, b"")
}

#[test]
fn a_failing_validate_exports_its_span_count_start_failure_and_event() {
    let receiver = otlp::Receiver::start();
    let output = run_command(
        &receiver,
        &["validate", "--pipeline", "missing-observability-test.yaml"],
    );
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    receiver.assert_signals("runnel-transform", "transform.validate");
    let counted = |label: (&str, &str)| {
        receiver.metric_total("runnel-transform", "runnel-transform.commands", Some(label))
    };
    assert_eq!(counted(("operation", "transform.validate")), 1);
    assert_eq!(counted(("outcome", "failed")), 1);
    assert_eq!(counted(("code", "not_started")), 1);
    assert_eq!(
        receiver.metric_total(
            "runnel-transform",
            "runnel-transform.start_failures",
            Some(("class", "validation"))
        ),
        1
    );
    let finished = receiver
        .log_events()
        .into_iter()
        .find(|event| event["operation"] == "transform.validate")
        .expect("the finish event reached the collector");
    assert_eq!(finished["outcome"], "failed");
    assert_eq!(finished["code"], "not_started");
}

#[test]
fn a_command_with_its_own_span_is_counted_once() {
    let receiver = otlp::Receiver::start();
    let output = run_command(
        &receiver,
        &["run", "--pipeline", "missing-observability-test.yaml"],
    );
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let commands = |label: Option<(&str, &str)>| {
        receiver.metric_total("runnel-transform", "runnel-transform.commands", label)
    };
    assert_eq!(commands(Some(("operation", "transform.run"))), 1);
    assert_eq!(commands(None), 1, "one command, one count");
}

#[test]
fn a_command_that_only_prints_exports_no_span_or_count() {
    let receiver = otlp::Receiver::start();
    let output = run_command(&receiver, &["completions", "bash"]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    assert!(receiver.span_names("runnel-transform").is_empty());
    assert_eq!(
        receiver.metric_total("runnel-transform", "runnel-transform.commands", None),
        0
    );
}
