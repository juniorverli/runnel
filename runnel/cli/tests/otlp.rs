#![cfg(all(feature = "otel-otlp", feature = "http", feature = "localfs"))]
#[path = "../../../dev/test-fixtures/src/otlp.rs"]
mod otlp;
#[allow(dead_code)]
#[path = "audit_regression/source.rs"]
mod source;

use std::{path::PathBuf, process::Command};

struct Project(PathBuf);

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn exercise(receiver: Option<&otlp::Receiver>) {
    let source = source::MockSource::start();
    let authority = format!("127.0.0.1:{}", source.port());
    let directory = Project(std::env::temp_dir().join(format!(
        "runnel-otlp-{}-{}",
        std::process::id(),
        receiver.is_some()
    )));
    let fixture =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/audit-battery/native");
    for path in [
        "connections/connection.yaml",
        "manifests/fase1-items/manifest.yaml",
    ] {
        let mut text = std::fs::read_to_string(fixture.join(path))
            .unwrap()
            .replace("127.0.0.1:18081", &authority);
        if path.starts_with("connections/") {
            // A freshness check over the records' timestamp field: its newest value is a record
            // value that must stay out of the collector's logs.
            text = text.replacen(
                "    sync_mode: incremental\n",
                "    sync_mode: incremental\n    quality:\n      freshness:\n        field: updated_at\n        max_age: P3660D\n",
                1,
            );
            text = text.replacen(
                "streams:\n",
                "destination:\n  manifest: local\n  config:\n    path: data\n    format: parquet\nstreams:\n",
                1,
            );
        }
        let target = directory.0.join(path);
        std::fs::create_dir_all(target.parent().unwrap()).unwrap();
        std::fs::write(target, text).unwrap();
    }
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    otlp::clean_environment(&mut command);
    command
        .current_dir(&directory.0)
        .args(["run", "--connection", "connections/connection.yaml"]);
    let output = if let Some(receiver) = receiver {
        command.env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint());
        otlp::run(&mut command, b"")
    } else {
        command.env("NO_PROXY", &authority);
        otlp::without_endpoint(&mut command, b"")
    };
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!String::from_utf8_lossy(&output.stderr).contains("runnel_telemetry_"));
}

#[test]
fn configured_receiver_gets_all_three_signals() {
    let receiver = otlp::Receiver::start();
    exercise(Some(&receiver));
    receiver.assert_signals("runnel", "runnel.run");
    let logs = receiver.log_text();
    // The quality event is exported, without the newest timestamp the mock source served.
    assert!(logs.contains("runnel_quality_checks"), "{logs}");
    assert!(!logs.contains("2026-01-26"), "{logs}");
}

#[test]
fn no_endpoint_starts_no_export() {
    exercise(None);
}
