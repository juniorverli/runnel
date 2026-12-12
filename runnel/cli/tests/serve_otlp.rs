#![cfg(all(unix, feature = "otel-otlp", feature = "http", feature = "localfs"))]
//! `runnel serve --connection` with a collector: each run phase reaches the collector once,
//! exported by the `run` child that executed it, not again by the service that relays its line.
#[allow(dead_code)]
#[path = "../../../dev/test-fixtures/src/otlp.rs"]
mod otlp;
#[allow(dead_code)]
#[path = "audit_regression/source.rs"]
mod source;

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

struct Project(PathBuf);

impl Drop for Project {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn project(authority: &str) -> Project {
    let directory =
        Project(std::env::temp_dir().join(format!("runnel-serve-otlp-{}", std::process::id())));
    let fixture =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/audit-battery/native");
    for path in [
        "connections/connection.yaml",
        "manifests/fase1-items/manifest.yaml",
    ] {
        let mut text = std::fs::read_to_string(fixture.join(path))
            .unwrap()
            .replace("127.0.0.1:18081", authority);
        if path.starts_with("connections/") {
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
    directory
}

fn post_run(port: u16) -> u16 {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Ok(mut stream) = TcpStream::connect(("127.0.0.1", port)) {
            stream
                .set_read_timeout(Some(Duration::from_secs(60)))
                .unwrap();
            write!(
                stream,
                "POST /run HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
            let mut answer = String::new();
            stream.read_to_string(&mut answer).unwrap();
            return answer.split(' ').nth(1).unwrap().parse().unwrap();
        }
        assert!(Instant::now() < deadline, "runnel serve never listened");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn a_hosted_child_lifecycle_event_is_exported_once() {
    let receiver = otlp::Receiver::start();
    let source = source::MockSource::start();
    let directory = project(&format!("127.0.0.1:{}", source.port()));
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    otlp::clean_environment(&mut command);
    let service = command
        .current_dir(&directory.0)
        .args(["serve", "--bind", "127.0.0.1", "--port", &port.to_string()])
        .args(["--connection", "connections/connection.yaml"])
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", receiver.endpoint())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let status = post_run(port);
    let terminated = Command::new("kill")
        .args(["-TERM", &service.id().to_string()])
        .status()
        .unwrap();
    assert!(terminated.success());
    let output = service.wait_with_output().unwrap();
    assert_eq!(status, 200, "{}", String::from_utf8_lossy(&output.stderr));
    let mut seen = BTreeMap::<String, usize>::new();
    for event in receiver.log_events() {
        if event["event"] == "runnel_run_lifecycle" {
            let key = format!("{} {} {}", event["run_id"], event["phase"], event["state"]);
            *seen.entry(key).or_default() += 1;
        }
    }
    assert!(!seen.is_empty(), "no lifecycle event reached the collector");
    for (event, count) in &seen {
        assert_eq!(*count, 1, "{event} was exported {count} times: {seen:?}");
    }
}
