//! `runnel run` over a `files` source on an object-store emulator: the objects under an `s3://`
//! (floci) or `az://` (floci-az) prefix are listed, read once, consumed by the cursor, and a new
//! object is the only one read by the next run. The settings and the credentials of the store are
//! the Pipeline's `source` block, named as its destination of the same store names them.
//!
//! The objects are CSV, so the test needs no Parquet writer; the Parquet proof of the same stores
//! is `transform/cli/tests/emulator_object_stores.rs`. Every test is `#[ignore]`d by default and
//! returns early unless its emulator environment variable is set.
#![cfg(all(
    feature = "files",
    feature = "localfs",
    any(feature = "s3", feature = "azure")
))]

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};

use serde_json::Value;

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn http_put(endpoint: &str, head: &str, body: &[u8]) -> String {
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let mut socket = TcpStream::connect(authority).expect("connect emulator");
    socket
        .set_read_timeout(Some(std::time::Duration::from_secs(20)))
        .unwrap();
    socket.write_all(head.as_bytes()).unwrap();
    socket.write_all(body).unwrap();
    let mut answer = Vec::new();
    socket.read_to_end(&mut answer).unwrap();
    String::from_utf8_lossy(&answer).into_owned()
}

/// A bundle in a directory of its own: `manifests/raw-orders` (the files document) and a Pipeline
/// whose `source` block is `source_block`, writing to a local directory.
struct Bundle {
    root: PathBuf,
    pipeline: PathBuf,
}

impl Bundle {
    fn new(name: &str, stream_path: &str, source_block: &str) -> Self {
        let root = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!(
            "runnel-files-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&root);
        let manifest_directory = root.join("manifests").join("raw-orders");
        std::fs::create_dir_all(&manifest_directory).expect("create the manifest directory");
        std::fs::create_dir_all(root.join("pipelines")).expect("create the pipelines directory");
        std::fs::write(
            manifest_directory.join("manifest.yaml"),
            format!(
                "api_version: runnel/v1\nkind: files\nformat: csv\nstreams:\n  - name: orders\n    path: {stream_path}\n    primary_key: [id]\n    columns:\n      - {{name: id, type: integer, nullable: false}}\n      - {{name: customer, type: string}}\n"
            ),
        )
        .expect("write the files document");
        let pipeline = root.join("pipelines").join("files-run.yaml");
        std::fs::write(
            &pipeline,
            format!(
                "api_version: runnel/v1\nkind: pipeline\nid: files-run\nsource:\n  manifest: raw-orders\n{source_block}destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\nstreams:\n  - name: orders\n    sync_mode: incremental\noutput:\n  prefix: orders\n  write_mode: append\n",
                root.join("out").display()
            ),
        )
        .expect("write the pipeline");
        Self { root, pipeline }
    }

    /// One `runnel run`: its JSON result. The run must exit 0.
    fn run(&self, key: &str, environment: &[(&str, &str)]) -> Value {
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["run", "--json", "--idempotency-key", key, "--pipeline"])
            .arg(&self.pipeline)
            .current_dir(&self.root)
            .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
            .env_remove("RUNNEL_GCS_LOOPBACK_ENDPOINT")
            .env_remove("AWS_SESSION_TOKEN")
            .envs(environment.iter().copied())
            .stdin(Stdio::null())
            .output()
            .expect("run runnel");
        let result: Value = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(0), "{key}: {result} {stderr}");
        result
    }
}

impl Drop for Bundle {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

/// The rows the outputs of a run committed.
fn output_records(result: &Value) -> u64 {
    result["outputs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|output| output["records"].as_u64())
        .sum()
}

/// The proof, whatever the store: `put` writes one object of the store under a key.
fn assert_a_run_reads_a_prefix_once(
    name: &str,
    stream_path: &str,
    source_block: &str,
    environment: &[(&str, &str)],
    put: &dyn Fn(&str, &[u8]),
) {
    let bundle = Bundle::new(name, stream_path, source_block);
    // Two objects, a marker that is not read, and an object of a sibling prefix that is not this one.
    put("exports/orders/a.csv", b"id,customer\n1,ana\n2,bo\n");
    put("exports/orders/b.csv", b"id,customer\n3,cy\n");
    put("exports/orders/_SUCCESS", b"");
    put("exports/orders_old/z.csv", b"id,customer\n99,zed\n");

    let first = bundle.run("files-1", environment);
    assert_eq!(first["status"], "succeeded", "{first}");
    assert_ne!(first["idle"], true, "{first}");
    assert_eq!(output_records(&first), 3, "{first}");

    // Nothing new: the cursor holds both objects.
    let second = bundle.run("files-2", environment);
    assert_eq!(second["idle"], true, "{second}");

    // A new object is the only one read.
    put("exports/orders/c.csv", b"id,customer\n4,di\n5,ed\n");
    let third = bundle.run("files-3", environment);
    assert_eq!(third["status"], "succeeded", "{third}");
    assert_eq!(output_records(&third), 2, "{third}");

    let fourth = bundle.run("files-4", environment);
    assert_eq!(fourth["idle"], true, "{fourth}");
}

#[cfg(feature = "s3")]
#[test]
#[ignore = "needs the floci AWS emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
fn s3_emulator_run_reads_a_files_prefix() {
    if std::env::var("RUNNEL_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
        return;
    }
    let endpoint =
        std::env::var("FLOCI_AWS_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let bucket = format!(
        "files-run-s3-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let create = http_put(
        &endpoint,
        &format!(
            "PUT /{bucket} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ),
        b"",
    );
    assert!(create.starts_with("HTTP/1.1 200"), "{create}");
    let put = |key: &str, body: &[u8]| {
        let answer = http_put(
            &endpoint,
            &format!(
                "PUT /{bucket}/{key} HTTP/1.1\r\nHost: {authority}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            ),
            body,
        );
        assert!(answer.starts_with("HTTP/1.1 200"), "{key}: {answer}");
    };
    assert_a_run_reads_a_prefix_once(
        "s3",
        &format!("s3://{bucket}/exports/orders/"),
        &format!(
            "  config:\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n"
        ),
        &[
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ],
        &put,
    );
}

#[cfg(feature = "azure")]
#[test]
#[ignore = "needs the floci-az emulator (RUNNEL_TEST_FLOCI_AZ)"]
fn azure_emulator_run_reads_a_files_prefix() {
    let Ok(endpoint) = std::env::var("RUNNEL_TEST_FLOCI_AZ") else {
        return;
    };
    const KEY_ENV: &str = "RUNNEL_TEST_FLOCI_AZ_KEY";
    let key = std::env::var(KEY_ENV)
        .unwrap_or_else(|_| "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=".to_owned());
    let authority = endpoint.trim_start_matches("http://").trim_end_matches('/');
    let container = format!(
        "files-run-az-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let create = http_put(
        &endpoint,
        &format!(
            "PUT /devacct/{container}?restype=container HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ),
        b"",
    );
    assert!(create.starts_with("HTTP/1.1 201"), "{create}");
    let put = |name: &str, body: &[u8]| {
        let answer = http_put(
            &endpoint,
            &format!(
                "PUT /devacct/{container}/{name} HTTP/1.1\r\nHost: {authority}\r\nx-ms-version: 2021-08-06\r\nx-ms-blob-type: BlockBlob\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            ),
            body,
        );
        assert!(answer.starts_with("HTTP/1.1 201"), "{name}: {answer}");
    };
    assert_a_run_reads_a_prefix_once(
        "azure",
        &format!("az://{container}/exports/orders/"),
        &format!(
            "  config:\n    account: devacct\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    auth: shared_key\n  secrets:\n    secret: env:{KEY_ENV}\n"
        ),
        &[(KEY_ENV, &key)],
        &put,
    );
}
