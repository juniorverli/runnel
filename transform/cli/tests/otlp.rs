#![cfg(feature = "otel-otlp")]
#[path = "../../../dev/test-fixtures/src/otlp.rs"]
mod otlp;

use std::process::Command;

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel-transform"));
    otlp::clean_environment(&mut command);
    command.args(["run", "--connection", "missing-observability-test.yaml"]);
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
