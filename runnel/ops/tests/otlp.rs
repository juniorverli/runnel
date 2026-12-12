#![cfg(feature = "otel-otlp")]
#[path = "../../../dev/test-fixtures/src/otlp.rs"]
mod otlp;

use std::process::Command;

fn command() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel-ops"));
    otlp::clean_environment(&mut command);
    command.args(["gc", "--min-age-hours", "0"]);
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
    receiver.assert_signals("runnel-ops", "runnel-ops.gc");
}

#[test]
fn no_endpoint_starts_no_export() {
    let result = otlp::without_endpoint(&mut command(), b"");
    assert_eq!(result.status.code(), Some(2), "{result:?}");
}
