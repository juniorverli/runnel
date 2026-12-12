//! `runnel-transform run` refuses removed limit and batching resource flags naming the
//! Connection keys, keeps `--memory-limit-bytes`, and uses the Connection's `limits` and
//! `resources`.

use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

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
            "transform-u16-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        // The workspace is the `connections` folder of a bundle, beside its `manifests`.
        let dir = dir.join("connections");
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        std::fs::write(&path, contents).unwrap();
        path
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn transform(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel-transform"))
        .args(args)
        .output()
        .expect("runnel-transform executes")
}

#[test]
fn removed_limit_and_resource_flags_exit_64_and_name_connection_key() {
    for (flag, key) in REMOVED_LIMIT_FLAGS
        .iter()
        .chain(REMOVED_RESOURCE_FLAGS.iter())
    {
        let output = transform(&["run", flag, "10"]);
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(
            output.status.code(),
            Some(64),
            "expected exit 64 for `runnel-transform run {flag} 10`:\n{stderr}"
        );
        assert!(
            stderr.contains(key),
            "expected stderr for `runnel-transform run {flag} 10` to name `{key}`:\n{stderr}"
        );
    }
}

#[test]
fn memory_limit_bytes_flag_remains_accepted_on_transform_run() {
    let output = transform(&["run", "--memory-limit-bytes", "134217728", "--help"]);
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn transform_run_uses_connection_resources_and_refuses_connection_memory_limit_bytes() {
    let ws = Workspace::new("transform-resources");
    ws.write("query.sql", "SELECT id FROM items\n");
    let origin_dir = ws.0.join("origin");
    std::fs::create_dir_all(&origin_dir).unwrap();
    std::fs::create_dir_all(ws.0.join("../manifests/upstream")).unwrap();
    ws.write(
        "../manifests/upstream/manifest.yaml",
        &format!(
            r#"api_version: runnel/v1
kind: runnel-view
origin:
  connection_id: upstream
  path: {}
  format: parquet
streams:
  - name: items
"#,
            origin_dir.display()
        ),
    );
    let conn_mem = ws.write(
        "conn-mem.yaml",
        r#"api_version: runnel/v1
kind: connection
id: transform-mem
source:
  manifest: upstream
destination:
  manifest: local
  config:
    path: out
    format: parquet
streams:
  - name: items
    sync_mode: incremental
transform:
  outputs:
    out_items:
      sql: query.sql
      primary_key: [id]
output:
  write_mode: append_deduped
  schema:
    type: object
    properties:
      id: {type: integer}
    required: [id]
  stream_schemas:
    out_items:
      type: object
      properties:
        id: {type: integer}
      required: [id]
resources:
  memory_limit_bytes: 134217728
"#,
    );
    let out_mem = transform(&["validate", "--connection", conn_mem.to_str().unwrap()]);
    let combined_mem = format!(
        "{}{}",
        String::from_utf8_lossy(&out_mem.stdout),
        String::from_utf8_lossy(&out_mem.stderr)
    );
    assert_eq!(out_mem.status.code(), Some(2), "{combined_mem}");
    assert!(
        combined_mem.contains("--memory-limit-bytes"),
        "{combined_mem}"
    );

    // Oversized batch_bytes + record_bytes in Connection resources is rejected against
    // `--memory-limit-bytes`, proving `runnel-transform run` reads Connection `resources`.
    let conn_res = ws.write(
        "conn-res.yaml",
        r#"api_version: runnel/v1
kind: connection
id: transform-res
source:
  manifest: upstream
destination:
  manifest: local
  config:
    path: out
    format: parquet
streams:
  - name: items
    sync_mode: incremental
transform:
  outputs:
    out_items:
      sql: query.sql
      primary_key: [id]
output:
  write_mode: append_deduped
  schema:
    type: object
    properties:
      id: {type: integer}
    required: [id]
  stream_schemas:
    out_items:
      type: object
      properties:
        id: {type: integer}
      required: [id]
resources:
  batch_bytes: 67108864
  record_bytes: 67108864
"#,
    );
    let out_res = transform(&[
        "run",
        "--connection",
        conn_res.to_str().unwrap(),
        "--memory-limit-bytes",
        "134217728",
        "--json",
    ]);
    let combined_res = format!(
        "{}{}",
        String::from_utf8_lossy(&out_res.stdout),
        String::from_utf8_lossy(&out_res.stderr)
    );
    assert_eq!(out_res.status.code(), Some(2), "{combined_res}");
    assert!(
        combined_res.contains("resources_invalid"),
        "expected runnel-transform run to apply Connection resources and refuse 8x(batch+record) > memory:\n{combined_res}"
    );
}
