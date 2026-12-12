//! Limits and batching resources live only in the Connection document;
//! `--memory-limit-bytes` is the only resource flag and is refused in the Connection.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]

#[path = "support/native.rs"]
mod native;
use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;

static NEXT: AtomicUsize = AtomicUsize::new(0);

const REMOVED_LIMIT_FLAGS: &[(&str, &str)] = &[
    ("--max-requests", "limits.max_requests"),
    ("--max-pages", "limits.max_pages"),
    ("--max-records", "limits.max_records"),
    ("--max-response-bytes", "limits.max_response_bytes"),
    ("--max-total-bytes", "limits.max_total_bytes"),
    ("--max-partitions", "limits.max_partitions"),
    ("--max-retries", "limits.max_retries"),
    (
        "--max-retry-delay-seconds",
        "limits.max_retry_delay_seconds",
    ),
    ("--deadline-seconds", "limits.deadline_seconds"),
];

const REMOVED_RESOURCE_FLAGS: &[(&str, &str)] = &[
    ("--batch-records", "resources.batch_records"),
    ("--batch-bytes", "resources.batch_bytes"),
    ("--record-bytes", "resources.record_bytes"),
    ("--parent-cache-bytes", "resources.parent_cache_bytes"),
];

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-u16-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        // The workspace is the `connections` folder of a bundle, beside its `manifests`.
        let dir = dir.join("connections");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::create_dir_all(dir.join("../manifests/src")).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, native::native_text(contents)).unwrap();
        path
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn runnel(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .output()
        .expect("runnel executes")
}

fn assert_flag_refused(subcommand: &[&str], flag: &str, replacement: &str) {
    let mut args: Vec<&str> = subcommand.to_vec();
    args.push(flag);
    args.push("10");
    let output = runnel(&args);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.code(),
        Some(64),
        "expected exit 64 for `runnel {}`:\nstderr:\n{stderr}",
        args.join(" ")
    );
    assert!(
        stderr.contains(replacement),
        "expected stderr for `runnel {}` to name `{replacement}`:\n{stderr}",
        args.join(" ")
    );
}

#[test]
fn removed_limit_flags_exit_64_and_name_connection_key() {
    for subcommand in [
        &["run"][..],
        &["discover"][..],
        &["dry-run"][..],
        &["check"][..],
        &["read"][..],
    ] {
        for (flag, key) in REMOVED_LIMIT_FLAGS {
            assert_flag_refused(subcommand, flag, key);
        }
    }
}

#[test]
fn removed_resource_flags_exit_64_and_name_connection_key() {
    for subcommand in [&["run"][..], &["serve"][..]] {
        for (flag, key) in REMOVED_RESOURCE_FLAGS {
            assert_flag_refused(subcommand, flag, key);
        }
    }
}

#[test]
fn memory_limit_bytes_flag_remains_accepted_on_run_and_serve() {
    for subcommand in [&["run"][..], &["serve"][..]] {
        let output = runnel(&[subcommand[0], "--memory-limit-bytes", "134217728", "--help"]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            output.status.code(),
            Some(0),
            "`runnel {} --memory-limit-bytes ... --help` should not be refused:\n{stderr}",
            subcommand[0]
        );
    }
}

#[cfg(feature = "airbyte-import")]
#[test]
fn connection_memory_limit_bytes_is_refused_naming_cli_flag() {
    let ws = Workspace::new("conn-mem-refused");
    ws.write(
        "../manifests/src/manifest.yaml",
        r#"type: DeclarativeSource
version: 0.1.0
check: {type: CheckStream, stream_names: [items]}
streams:
  - type: DeclarativeStream
    name: items
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url: https://example.invalid/items
      record_selector:
        type: RecordSelector
        extractor: {type: DpathExtractor, field_path: [items]}
"#,
    );
    let conn = ws.write(
        "connection.yaml",
        r#"api_version: runnel/v1
kind: connection
id: test-conn
source:
  manifest: src
destination:
  manifest: local
  config:
    path: out
    format: parquet
streams:
  - name: items
resources:
  memory_limit_bytes: 134217728
"#,
    );
    let output = runnel(&["validate", "--connection", conn.to_str().unwrap()]);
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.status.code(), Some(2), "{combined}");
    assert!(
        combined.contains("RNL-CONNECTION-LIMITS-INVALID"),
        "{combined}"
    );
    assert!(
        combined.contains("/resources/memory_limit_bytes"),
        "{combined}"
    );
    assert!(
        combined.contains("--memory-limit-bytes"),
        "diagnostic must name --memory-limit-bytes:\n{combined}"
    );
}

#[cfg(all(feature = "http", feature = "localfs"))]
fn start_paginated_server(pages: usize) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock server");
    let addr = listener.local_addr().unwrap();
    let host_port = format!("127.0.0.1:{}", addr.port());
    let handle = thread::spawn(move || {
        for page in 1..=pages {
            let Ok((mut stream, _)) = listener.accept() else {
                break;
            };
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf);
            let next = if page < pages {
                format!(",\"next\":\"http://{}/items?page={}\"", addr, page + 1)
            } else {
                String::new()
            };
            let body = format!(
                "{{\"items\":[{{\"id\":{}}}, {{\"id\":{}}}]{}}}",
                page * 2 - 1,
                page * 2,
                next
            );
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = stream.write_all(response.as_bytes());
        }
    });
    (host_port, handle)
}

#[cfg(all(feature = "http", feature = "localfs"))]
fn write_mock_connection(ws: &Workspace, host_port: &str, extra_yaml: &str) -> PathBuf {
    ws.write(
        "../manifests/src/manifest.yaml",
        &format!(
            r#"type: DeclarativeSource
version: 0.1.0
check: {{type: CheckStream, stream_names: [items]}}
streams:
  - type: DeclarativeStream
    name: items
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url: http://{host_port}/items
      paginator:
        type: DefaultPaginator
        pagination_strategy:
          type: CursorPagination
          cursor_value: "{{{{ response.next }}}}"
        page_token_option:
          type: RequestPath
      record_selector:
        type: RecordSelector
        extractor: {{type: DpathExtractor, field_path: [items]}}
"#
        ),
    );
    ws.write(
        "connection.yaml",
        &format!(
            r#"api_version: runnel/v1
kind: connection
id: test-conn
source:
  manifest: src
  network:
    allow_hosts: [127.0.0.1]
    insecure_http_hosts: ["{host_port}"]
destination:
  manifest: local
  config:
    path: out
    format: parquet
streams:
  - name: items
    sync_mode: full_refresh
output:
  write_mode: append
  schema:
    type: object
    properties:
      id: {{type: integer}}
{extra_yaml}"#
        ),
    )
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn run_uses_connection_limits_and_resources() {
    // 1. Connection `limits.max_requests: 1` stops a 2-page source with budget failure.
    let (host_port, _server) = start_paginated_server(2);
    let ws = Workspace::new("run-uses-limits");
    let conn = write_mock_connection(
        &ws,
        &host_port,
        "limits:\n  max_requests: 1\n  max_retries: 0\n",
    );
    let output = runnel(&["run", "--connection", conn.to_str().unwrap(), "--json"]);
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.status.code(), Some(3), "{combined}");
    assert!(
        combined.contains("budget") || combined.contains("RNL-RUN-BUDGET"),
        "{combined}"
    );

    // 2. Connection `resources` values reach `runnel run` unchanged.
    let (host_port2, server2) = start_paginated_server(1);
    let ws2 = Workspace::new("run-uses-resources");
    let conn2 = write_mock_connection(
        &ws2,
        &host_port2,
        "resources:\n  batch_records: 321\n  batch_bytes: 262144\n  record_bytes: 1048576\n  parent_cache_bytes: 33554432\n",
    );
    let output2 = runnel(&[
        "--log-level",
        "debug",
        "run",
        "--connection",
        conn2.to_str().unwrap(),
        "--memory-limit-bytes",
        "134217728",
        "--json",
    ]);
    let _ = server2.join();
    let stderr2 = String::from_utf8_lossy(&output2.stderr);
    assert_eq!(
        output2.status.code(),
        Some(0),
        "stdout:\n{}\nstderr:\n{stderr2}",
        String::from_utf8_lossy(&output2.stdout)
    );
    let resources_line = stderr2
        .lines()
        .find(|line| line.contains("runnel_run_resources"))
        .unwrap_or_else(|| panic!("missing runnel_run_resources event in stderr:\n{stderr2}"));
    let event: serde_json::Value = serde_json::from_str(resources_line).unwrap();
    assert_eq!(event["run_memory_bytes"], 134_217_728);
    assert_eq!(event["batch_bytes"], 262_144);
    assert_eq!(event["record_bytes"], 1_048_576);
    assert_eq!(event["parent_cache_bytes"], 33_554_432);
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn read_connection_uses_connection_limits() {
    let (host_port, _server) = start_paginated_server(2);
    let ws = Workspace::new("read-uses-limits");
    let conn = write_mock_connection(
        &ws,
        &host_port,
        "limits:\n  max_requests: 1\n  max_retries: 0\n",
    );
    let output = runnel(&["read", "--connection", conn.to_str().unwrap()]);
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !output.status.success(),
        "expected read to fail on connection limits.max_requests: 1:\n{combined}"
    );
    assert!(combined.contains("RNL-RUN-BUDGET"), "{combined}");
}
