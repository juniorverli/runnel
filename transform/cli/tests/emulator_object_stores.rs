//! End-to-end Runnel Transform stage tests against the three real object-store emulators (`floci-gcp`,
//! `floci` S3, and `floci-az`): each stage reads a local origin and writes its output table as
//! Parquet objects under the stage's own connection in the emulator bucket or container.

#[path = "support/local_origin.rs"]
mod local_origin;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::{Value, json};

/// Runs `command` and collects its output, killing it after three minutes so a hang fails the test
/// with a message instead of holding the shared build lock.
fn output_within(command: &mut std::process::Command) -> std::process::Output {
    use std::io::Read;
    let mut child = command
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn child process");
    let mut stdout = child.stdout.take().expect("piped stdout");
    let mut stderr = child.stderr.take().expect("piped stderr");
    let out_reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stdout.read_to_end(&mut buf);
        buf
    });
    let err_reader = std::thread::spawn(move || {
        let mut buf = Vec::new();
        let _ = stderr.read_to_end(&mut buf);
        buf
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(180);
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll child process") {
            break status;
        }
        if std::time::Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the child process did not finish within three minutes");
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    std::process::Output {
        status,
        stdout: out_reader.join().expect("stdout reader"),
        stderr: err_reader.join().expect("stderr reader"),
    }
}

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn run_stage(name: &str, destination: &str, environment: &[(&str, &str)]) -> Value {
    let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
        "transform-emu-{name}-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&bundle);
    let dir: PathBuf = bundle.join("connections");
    std::fs::create_dir_all(&dir).expect("create the test directory");
    let origin = dir.join("origin");
    local_origin::publish(
        &dir.join("origin-documents"),
        &origin,
        "origin-1",
        vec![
            json!({"reading_id": "a", "value": 1}),
            json!({"reading_id": "b", "value": 2}),
        ],
    );
    let connection = local_origin::write_stage(&dir, &origin, "reading-stage", destination);
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel-transform"));
    command
        .args([
            "run",
            "--json",
            "--idempotency-key",
            "emu-objects-1",
            "--connection",
        ])
        .arg(&connection)
        .env_remove("RUNNEL_CONNECTION_CONFIG_SHA256")
        .env_remove("RUNNEL_GCS_LOOPBACK_ENDPOINT")
        .env_remove("RUNNEL_TRANSFORM_LOG_LEVEL")
        .envs(environment.iter().copied())
        .current_dir(&dir)
        .stdin(Stdio::null());
    let output = output_within(&mut command);
    let result: Value = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let _ = std::fs::remove_dir_all(&bundle);
    assert_eq!(output.status.code(), Some(0), "{result} {stderr}");
    assert_eq!(result["status"], "succeeded", "{result}");
    result
}

fn assert_only_the_stage_table(keys: &[String]) {
    let data: Vec<&String> = keys
        .iter()
        .filter(|key| key.ends_with(".parquet"))
        .collect();
    assert!(!data.is_empty(), "no data object: {keys:?}");
    assert!(
        data.iter()
            .all(|key| key.contains("reading-stage--reading_totals")),
        "a data object outside the stage's table: {data:?}"
    );
}

fn http_request(endpoint: &str, request: &str) -> String {
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let mut socket = TcpStream::connect(authority).expect("connect emulator");
    socket
        .set_read_timeout(Some(std::time::Duration::from_secs(20)))
        .unwrap();
    socket.write_all(request.as_bytes()).unwrap();
    let mut answer = String::new();
    socket.read_to_string(&mut answer).unwrap();
    answer
}

fn response_body(raw: &str) -> &str {
    raw.split_once("\r\n\r\n")
        .map(|(_, body)| body)
        .unwrap_or(raw)
}

#[cfg(any(feature = "s3", feature = "azure"))]
fn xml_tag_values(xml: &str, tag: &str) -> Vec<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let mut out = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else {
            break;
        };
        out.push(after[..end].to_owned());
        rest = &after[end + close.len()..];
    }
    out
}

#[test]
#[ignore = "needs the floci-gcp emulator"]
fn gcs_emulator_stage_writes_its_table() {
    if std::env::var_os("RUNNEL_TEST_FLOCI_GCP").is_none() {
        return;
    }
    let endpoint = std::env::var("RUNNEL_FLOCI_GCP_ENDPOINT")
        .unwrap_or_else(|_| "http://127.0.0.1:4588".to_owned());
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let bucket = format!(
        "transform-gcs-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let body = format!(r#"{{"name":"{bucket}"}}"#);
    let create = http_request(
        &endpoint,
        &format!(
            "POST /storage/v1/b?project=test HTTP/1.1\r\nHost: {authority}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        ),
    );
    assert!(create.starts_with("HTTP/1.1 200"), "{create}");

    run_stage(
        "gcs",
        &format!(
            "destination:\n  manifest: gcs\n  config:\n    bucket: {bucket}\n    format: parquet\n"
        ),
        &[("RUNNEL_GCS_LOOPBACK_ENDPOINT", &endpoint)],
    );

    let listed = http_request(
        &endpoint,
        &format!(
            "GET /storage/v1/b/{bucket}/o HTTP/1.0\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(listed.starts_with("HTTP/1."), "{listed}");
    let json: Value = serde_json::from_str(response_body(&listed)).expect("parse GCS listing");
    let keys: Vec<String> = json["items"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|item| item["name"].as_str().map(str::to_owned))
        .collect();
    assert_only_the_stage_table(&keys);
}

#[cfg(feature = "s3")]
#[test]
#[ignore = "needs the floci AWS emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
fn s3_emulator_stage_writes_its_table() {
    if std::env::var("RUNNEL_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
        return;
    }
    let endpoint =
        std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let bucket = format!(
        "transform-s3-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let create = http_request(
        &endpoint,
        &format!(
            "PUT /{bucket} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(create.starts_with("HTTP/1.1 200"), "{create}");

    run_stage(
        "s3",
        &format!(
            "destination:\n  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet\n"
        ),
        &[
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ],
    );

    let listed = http_request(
        &endpoint,
        &format!(
            "GET /{bucket}?list-type=2 HTTP/1.1\r\nHost: {authority}\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(listed.starts_with("HTTP/1.1 200"), "{listed}");
    let keys = xml_tag_values(response_body(&listed), "Key");
    assert_only_the_stage_table(&keys);
}

#[cfg(feature = "azure")]
#[test]
#[ignore = "needs the floci-az emulator (RUNNEL_TEST_FLOCI_AZ)"]
fn azure_emulator_stage_writes_its_table() {
    let Ok(endpoint) = std::env::var("RUNNEL_TEST_FLOCI_AZ") else {
        return;
    };
    const KEY_ENV: &str = "RUNNEL_TEST_FLOCI_AZ_KEY";
    let key = std::env::var(KEY_ENV)
        .unwrap_or_else(|_| "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=".to_owned());
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let container = format!(
        "transform-az-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let create = http_request(
        &endpoint,
        &format!(
            "PUT /devacct/{container}?restype=container HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(create.starts_with("HTTP/1.1 201"), "{create}");

    run_stage(
        "azure",
        &format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: devacct\n    container: {container}\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{KEY_ENV}\n"
        ),
        &[(KEY_ENV, &key)],
    );

    let listed = http_request(
        &endpoint,
        &format!(
            "GET /devacct/{container}?restype=container&comp=list HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nConnection: close\r\n\r\n"
        ),
    );
    assert!(listed.starts_with("HTTP/1.1 200"), "{listed}");
    let keys = xml_tag_values(response_body(&listed), "Name");
    assert_only_the_stage_table(&keys);
}
