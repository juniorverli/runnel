//! End-to-end tests of `runnel status` on every destination type through its destination
//! contract (`open_control`). Each test seeds a real run through the core commit protocol
//! (`claim_run_with_manifest_inputs` + `finish_failed_run`), verifying `pending` while the lease
//! is held and terminal state after completion via `runnel status --connection`.
#![cfg(feature = "http")]

#[cfg(feature = "gcs")]
#[allow(dead_code)]
#[path = "audit_regression/fake_gcs.rs"]
mod fake_gcs;
#[path = "support/object_doubles.rs"]
mod object_doubles;

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use chrono::Utc;
use runnel_core::commit::{
    CommitControlPort, LeasePolicy, ManifestInputs, TerminalStatus, claim_run_with_manifest_inputs,
    finish_failed_run,
};
use serde_json::Value;

static NEXT: AtomicUsize = AtomicUsize::new(0);
const RUN_ID: &str = "11111111-1111-4111-8111-111111111111";
const CONNECTION_ID: &str = "ops-ctrl-conn";
#[cfg(feature = "azure")]
const AZURE_KEY_ENV: &str = "RUNNEL_TEST_AZURE_OPS_KEY";
#[cfg(feature = "azure")]
const AZURE_KEY_VALUE: &str = "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=";

struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-ops-ctrl-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        Self(dir.canonicalize().unwrap())
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, contents).unwrap();
        path
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn write_connection(workspace: &Workspace, destination_yaml: &str, output_yaml: &str) -> PathBuf {
    workspace.write(
        "manifests/pokeapi/manifest.yaml",
        include_str!("../../../sources/pokeapi/manifest.yaml"),
    );
    workspace.write(
        "connections/connection.yaml",
        &format!(
            "api_version: runnel/v1\nkind: connection\nid: {CONNECTION_ID}\nsource:\n  manifest: pokeapi\n{destination_yaml}streams:\n  - name: pokemon\n    sync_mode: full_refresh\n{output_yaml}"
        ),
    )
}

fn manifest_inputs(destination_type: &str, bucket: &str) -> ManifestInputs {
    ManifestInputs {
        schema_version: 1,
        source_sha256: "a".repeat(64),
        source_semantic_sha256: "b".repeat(64),
        connection_sha256: "c".repeat(64),
        connection_semantic_sha256: "d".repeat(64),
        destination_sha256: "e".repeat(64),
        destination_semantic_sha256: "f".repeat(64),
        source_type: Some("api".into()),
        destination_type: destination_type.into(),
        destination_bucket: bucket.into(),
        selected_streams: 1,
        selected_stream_names: vec![r#"[null,"pokemon"]"#.into()],
        runtime_execution_id: None,
    }
}

fn register_all() {
    #[cfg(feature = "localfs")]
    let _ = runnel_local::register_local();
    #[cfg(feature = "duckdb")]
    let _ = runnel_duckdb::register();
    #[cfg(feature = "gcs")]
    let _ = runnel_gcs::register_gcs();
    #[cfg(feature = "s3")]
    let _ = runnel_s3::register_s3();
    #[cfg(feature = "azure")]
    let _ = runnel_azure_blob::register_azure_blob();
    #[cfg(feature = "bigquery")]
    let _ = runnel_bigquery::bigquery_control::register();
    #[cfg(feature = "databricks")]
    let _ = runnel_databricks::register();
    #[cfg(feature = "postgres-destination")]
    let _ = runnel_postgres::destination::register_destination();
    #[cfg(feature = "mysql")]
    let _ = runnel_mysql::register();
    #[cfg(feature = "mssql")]
    let _ = runnel_mssql::register();
    runnel_core::secrets::register_syntax(std::sync::Arc::new(runnel_core::secrets::EnvSyntax));
}

fn claim_lease(store: &mut impl CommitControlPort, destination_type: &str, bucket: &str) -> u64 {
    register_all();
    let timeout = Duration::from_secs(10);
    let policy = LeasePolicy::new(
        Duration::from_secs(90),
        Duration::from_secs(10),
        Duration::from_secs(2),
        Duration::from_secs(60),
        Duration::from_secs(10),
    )
    .unwrap();
    let (_, fence) = claim_run_with_manifest_inputs(
        store,
        CONNECTION_ID,
        RUN_ID,
        "attempt-1",
        "test-owner",
        Utc::now(),
        policy,
        timeout,
        manifest_inputs(destination_type, bucket),
    )
    .expect("claim run lease");
    fence
}

fn finish_run(store: &mut impl CommitControlPort, fence: u64) {
    finish_failed_run(
        store,
        CONNECTION_ID,
        RUN_ID,
        "attempt-1",
        "test-owner",
        fence,
        Utc::now(),
        TerminalStatus::Failed,
        Some("execution_failed"),
        Duration::from_secs(10),
    )
    .expect("finish run");
}

fn runnel_status(connection: &Path, envs: &[(&str, &str)]) -> (Output, Value) {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_runnel"));
    cmd.args([
        "status",
        "--connection",
        connection.to_str().unwrap(),
        "--run-id",
        RUN_ID,
        "--json",
    ])
    .env_remove("RUNNEL_CONTROL_BUCKET")
    .env_remove("RUNNEL_GCS_LOOPBACK_ENDPOINT");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    let output = cmd.output().expect("run runnel status");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let json = serde_json::from_str::<Value>(&stdout).unwrap_or_else(|_| {
        panic!("expected JSON stdout; got stdout={stdout:?} stderr={stderr:?}")
    });
    (output, json)
}

fn assert_pending_then_terminal(
    store: &mut impl CommitControlPort,
    destination_type: &str,
    bucket: &str,
    connection: &Path,
    envs: &[(&str, &str)],
) {
    let fence = claim_lease(store, destination_type, bucket);
    let (pending_out, pending_val) = runnel_status(connection, envs);
    assert_eq!(pending_out.status.code(), Some(0), "{pending_val}");
    assert_eq!(pending_val["state"], "pending");
    assert_eq!(pending_val["run_id"], RUN_ID);

    finish_run(store, fence);
    let (done_out, done_val) = runnel_status(connection, envs);
    assert_eq!(done_out.status.code(), Some(0), "{done_val}");
    assert_eq!(done_val["state"], "failed");
    assert_eq!(done_val["error_code"], "execution_failed");
    assert_eq!(done_val["run_id"], RUN_ID);
}

#[cfg(feature = "localfs")]
#[test]
fn status_reads_a_local_directory_destination_through_connection() {
    let workspace = Workspace::new("status-local");
    let dir = workspace.path().join("store");
    let mut store = runnel_local::LocalObjectStore::new(dir.clone()).unwrap();
    let connection = write_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
            dir.display()
        ),
        "output:\n  write_mode: overwrite\n",
    );
    assert_pending_then_terminal(&mut store, "local", dir.to_str().unwrap(), &connection, &[]);
}

#[cfg(feature = "duckdb")]
#[test]
fn status_reads_a_duckdb_destination_through_connection() {
    let workspace = Workspace::new("status-duckdb");
    let db = workspace.path().join("control.duckdb");
    let connection = write_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: duckdb\n  config:\n    path: {}\n",
            db.display()
        ),
        "output:\n  write_mode: overwrite\n",
    );
    // DuckDB holds an exclusive file lock per open writer, so drop the handle before invoking the CLI.
    let fence = {
        let mut store = runnel_duckdb::DuckDbControlStore::open(&db).unwrap();
        claim_lease(&mut store, "duckdb", "")
    };
    let (pending_out, pending_val) = runnel_status(&connection, &[]);
    assert_eq!(pending_out.status.code(), Some(0), "{pending_val}");
    assert_eq!(pending_val["state"], "pending");

    {
        let mut store = runnel_duckdb::DuckDbControlStore::open(&db).unwrap();
        finish_run(&mut store, fence);
    }
    let (done_out, done_val) = runnel_status(&connection, &[]);
    assert_eq!(done_out.status.code(), Some(0), "{done_val}");
    assert_eq!(done_val["state"], "failed");
    assert_eq!(done_val["error_code"], "execution_failed");
}

#[cfg(feature = "s3")]
#[test]
fn status_reads_an_s3_destination_through_connection() {
    let workspace = Workspace::new("status-s3");
    let fake = object_doubles::FakeS3::start();
    let bucket = "s3-ops-bucket";
    let mut store = runnel_s3::ObjectStore::new(
        bucket.to_owned(),
        runnel_s3::S3StorageClient::loopback(fake.endpoint()).unwrap(),
    )
    .in_prefix("pokeapi/");
    let connection = write_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {}\n    allow_insecure_loopback: true\n    format: parquet\n",
            fake.endpoint()
        ),
        "output:\n  prefix: pokeapi/\n  write_mode: overwrite\n",
    );
    assert_pending_then_terminal(
        &mut store,
        "s3",
        bucket,
        &connection,
        &[
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ],
    );
}

#[cfg(feature = "azure")]
#[test]
fn status_reads_an_azure_blob_destination_through_connection() {
    let workspace = Workspace::new("status-azure");
    let fake = object_doubles::FakeAzureBlob::start();
    let account = "devacct";
    let container = "az-ops-container";
    let connection = write_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: {account}\n    container: {container}\n    endpoint: {}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{AZURE_KEY_ENV}\n",
            fake.endpoint()
        ),
        "output:\n  prefix: pokeapi/\n  write_mode: overwrite\n",
    );
    runnel_azure_blob::register_azure_blob().unwrap();
    runnel_core::secrets::register_syntax(std::sync::Arc::new(runnel_core::secrets::EnvSyntax));
    let loaded =
        runnel_core::load_connection(&connection, runnel_core::LoadScope::Selected, None).unwrap();
    struct FixedSecret(&'static str);
    impl runnel_core::execution::SecretPort for FixedSecret {
        fn access(
            &mut self,
            _: &str,
            _: Duration,
        ) -> Result<runnel_core::execution::SecretValue, runnel_core::execution::ExecutionError>
        {
            Ok(runnel_core::execution::SecretValue {
                value: self.0.to_owned(),
                version: "1".to_owned(),
            })
        }
    }
    let mut fixed = FixedSecret(AZURE_KEY_VALUE);
    let mut store =
        runnel_core::destinations::open_control(runnel_core::destinations::ControlRequest {
            loaded: &loaded,
            secrets: &mut fixed,
            configured_bucket: None,
            access: runnel_core::destinations::ControlAccess::ReadWrite,
        })
        .unwrap()
        .unwrap();
    assert_pending_then_terminal(
        &mut store,
        "azure_blob",
        container,
        &connection,
        &[(AZURE_KEY_ENV, AZURE_KEY_VALUE)],
    );
}

#[cfg(feature = "gcs")]
#[test]
fn status_reads_a_gcs_destination_through_connection() {
    let workspace = Workspace::new("status-gcs");
    let fake = fake_gcs::FakeGcs::start();
    let bucket = "gcs-ops-bucket";
    let mut store = runnel_gcs::GcsObjectStore::new(
        bucket.to_owned(),
        runnel_gcs_client::GoogleStorageClient::loopback(&fake.endpoint()).unwrap(),
    )
    .in_prefix("pokeapi/");
    let connection = write_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: gcs\n  config:\n    bucket: {bucket}\n    format: parquet\n"
        ),
        "output:\n  prefix: pokeapi/\n  write_mode: overwrite\n",
    );
    assert_pending_then_terminal(
        &mut store,
        "gcs",
        bucket,
        &connection,
        &[("RUNNEL_GCS_LOOPBACK_ENDPOINT", &fake.endpoint())],
    );
}

#[cfg(feature = "bigquery")]
#[test]
fn status_reads_a_bigquery_destination_through_connection() {
    let workspace = Workspace::new("status-bigquery");
    let fake = fake_gcs::FakeGcs::start();
    let control_bucket = "bq-ops-control";
    let mut store = runnel_gcs::GcsObjectStore::new(
        control_bucket.to_owned(),
        runnel_gcs_client::GoogleStorageClient::loopback(&fake.endpoint()).unwrap(),
    );
    let connection = write_connection(
        &workspace,
        "destination:\n  manifest: bigquery\n  config:\n    project_id: demo-project\n    dataset_id: analytics\n    location: US\n",
        "output:\n  table_prefix: runnel\n  write_mode: overwrite\n",
    );
    assert_pending_then_terminal(
        &mut store,
        "bigquery",
        "",
        &connection,
        &[
            ("RUNNEL_CONTROL_BUCKET", control_bucket),
            ("RUNNEL_GCS_LOOPBACK_ENDPOINT", &fake.endpoint()),
        ],
    );
}

fn write_incremental_connection(
    workspace: &Workspace,
    destination_yaml: &str,
    output_yaml: &str,
) -> PathBuf {
    workspace.write(
        "manifests/items/manifest.yaml",
        r#"api_version: runnel/v1
kind: manifest
id: items
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  properties: {}
base_url: https://example.invalid/
auth:
  type: none
streams:
  - name: items
    path: items
    method: GET
    records_path: [items]
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%dT%H:%M:%SZ"
      start: "2020-01-01T00:00:00Z"
      start_param: start
      inject_into: request_parameter
    schema:
      type: object
      properties:
        updated_at: {type: string, format: date-time}
"#,
    );
    workspace.write(
        "state.json",
        r#"{"type":"STREAM","stream":{"stream_descriptor":{"name":"items"},"stream_state":{"updated_at":"2026-09-27T12:30:00Z"}}}"#,
    );
    workspace.write(
        "connections/connection.yaml",
        &format!(
            "api_version: runnel/v1\nkind: connection\nid: {CONNECTION_ID}\nsource:\n  manifest: items\n{destination_yaml}streams:\n  - name: items\n    sync_mode: incremental\n{output_yaml}"
        ),
    )
}

fn runnel_state_reset(connection: &Path, stream_key: &str, envs: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_runnel"));
    cmd.args([
        "state",
        "reset",
        "--connection",
        connection.to_str().unwrap(),
        "--stream-key",
        stream_key,
        "--confirm",
        stream_key,
    ])
    .env_remove("RUNNEL_CONTROL_BUCKET")
    .env_remove("RUNNEL_GCS_LOOPBACK_ENDPOINT");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.output().expect("run runnel state reset")
}

fn runnel_state_import(connection: &Path, state_file: &Path, envs: &[(&str, &str)]) -> Output {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_runnel"));
    cmd.args([
        "state",
        "import",
        "--from",
        "airbyte",
        "--state-file",
        state_file.to_str().unwrap(),
        "--connection",
        connection.to_str().unwrap(),
    ])
    .env_remove("RUNNEL_CONTROL_BUCKET")
    .env_remove("RUNNEL_GCS_LOOPBACK_ENDPOINT");
    for (k, v) in envs {
        cmd.env(k, v);
    }
    cmd.output().expect("run runnel state import")
}

#[allow(dead_code)]
fn assert_state_import_and_reset_obey_lease(
    store: &mut impl CommitControlPort,
    destination_type: &str,
    bucket: &str,
    connection: &Path,
    state_file: &Path,
    envs: &[(&str, &str)],
) {
    // 1. State import into a fresh store succeeds.
    let imported = runnel_state_import(connection, state_file, envs);
    let import_out = format!(
        "{}{}",
        String::from_utf8_lossy(&imported.stdout),
        String::from_utf8_lossy(&imported.stderr)
    );
    assert_eq!(imported.status.code(), Some(0), "import: {import_out}");
    assert!(
        import_out.contains("Cursor import committed"),
        "{import_out}"
    );

    // 2. While an active run holds the lease, state reset and state import are both refused.
    let fence = claim_lease(store, destination_type, bucket);
    let reset_held = runnel_state_reset(connection, "items", envs);
    let reset_held_err = String::from_utf8_lossy(&reset_held.stderr);
    assert_eq!(reset_held.status.code(), Some(2), "{reset_held_err}");
    assert!(
        reset_held_err.contains("connection_active"),
        "reset while leased must fail with connection_active: {reset_held_err}"
    );

    let import_held = runnel_state_import(connection, state_file, envs);
    let import_held_err = String::from_utf8_lossy(&import_held.stderr);
    assert_eq!(import_held.status.code(), Some(2), "{import_held_err}");
    assert!(
        import_held_err.contains("connection_active"),
        "import while leased must fail with connection_active: {import_held_err}"
    );

    // 3. Once the run finishes and releases the lease, state reset succeeds and clears the cursor.
    finish_run(store, fence);
    let reset_ok = runnel_state_reset(connection, "items", envs);
    let reset_out = format!(
        "{}{}",
        String::from_utf8_lossy(&reset_ok.stdout),
        String::from_utf8_lossy(&reset_ok.stderr)
    );
    assert_eq!(reset_ok.status.code(), Some(0), "reset: {reset_out}");
    assert!(
        reset_out.contains("Cleared cursor checkpoint: yes."),
        "{reset_out}"
    );
}

#[cfg(feature = "localfs")]
#[test]
fn state_reset_does_not_initialize_an_empty_local_directory() {
    let workspace = Workspace::new("reset-empty-local");
    let store = workspace.path().join("store");
    fs::create_dir(&store).unwrap();
    let connection = write_incremental_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
            store.display()
        ),
        "output:\n  write_mode: append\n",
    );
    let reset = runnel_state_reset(&connection, "items", &[]);
    assert_eq!(reset.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&reset.stderr).contains("connection_not_found"));
    assert_eq!(fs::read_dir(store).unwrap().count(), 0);
}

#[cfg(feature = "localfs")]
#[test]
fn state_import_and_reset_work_on_local_directory_and_obey_lease() {
    let workspace = Workspace::new("state-local");
    let dir = workspace.path().join("store");
    let connection = write_incremental_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: local\n  config:\n    path: {}\n    format: parquet\n",
            dir.display()
        ),
        "output:\n  write_mode: append\n",
    );
    let state_file = workspace.path().join("state.json");
    // State import must create the directory when it does not exist yet.
    let imported = runnel_state_import(&connection, &state_file, &[]);
    assert_eq!(
        imported.status.code(),
        Some(0),
        "{}{}",
        String::from_utf8_lossy(&imported.stdout),
        String::from_utf8_lossy(&imported.stderr)
    );
    let mut store = runnel_local::LocalObjectStore::new(dir.clone()).unwrap();
    let fence = claim_lease(&mut store, "local", dir.to_str().unwrap());
    let reset_held = runnel_state_reset(&connection, "items", &[]);
    assert_eq!(reset_held.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&reset_held.stderr).contains("connection_active"),
        "{}",
        String::from_utf8_lossy(&reset_held.stderr)
    );
    finish_run(&mut store, fence);
    let reset_ok = runnel_state_reset(&connection, "items", &[]);
    assert_eq!(reset_ok.status.code(), Some(0));
    assert!(
        String::from_utf8_lossy(&reset_ok.stdout).contains("Cleared cursor checkpoint: yes."),
        "{}",
        String::from_utf8_lossy(&reset_ok.stdout)
    );
}

#[cfg(feature = "duckdb")]
#[test]
fn state_import_and_reset_work_on_duckdb_and_obey_lease() {
    let workspace = Workspace::new("state-duckdb");
    let db = workspace.path().join("control.duckdb");
    let connection = write_incremental_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: duckdb\n  config:\n    path: {}\n",
            db.display()
        ),
        "output:\n  write_mode: append\n",
    );
    let state_file = workspace.path().join("state.json");
    // 1. State import initializes the DuckDB file before the first run.
    let imported = runnel_state_import(&connection, &state_file, &[]);
    assert_eq!(
        imported.status.code(),
        Some(0),
        "{}{}",
        String::from_utf8_lossy(&imported.stdout),
        String::from_utf8_lossy(&imported.stderr)
    );
    // 2. While an active lease is recorded in the pointer, state reset is refused with connection_active.
    let fence = {
        let mut store = runnel_duckdb::DuckDbControlStore::open(&db).unwrap();
        claim_lease(&mut store, "duckdb", "")
    };
    let reset_held = runnel_state_reset(&connection, "items", &[]);
    assert_eq!(reset_held.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&reset_held.stderr).contains("connection_active"),
        "{}",
        String::from_utf8_lossy(&reset_held.stderr)
    );
    // 3. After releasing the lease, state reset succeeds and clears the cursor.
    {
        let mut store = runnel_duckdb::DuckDbControlStore::open(&db).unwrap();
        finish_run(&mut store, fence);
    }
    let reset_ok = runnel_state_reset(&connection, "items", &[]);
    assert_eq!(
        reset_ok.status.code(),
        Some(0),
        "{}{}",
        String::from_utf8_lossy(&reset_ok.stdout),
        String::from_utf8_lossy(&reset_ok.stderr)
    );
    assert!(
        String::from_utf8_lossy(&reset_ok.stdout).contains("Cleared cursor checkpoint: yes."),
        "{}",
        String::from_utf8_lossy(&reset_ok.stdout)
    );
}

#[cfg(feature = "s3")]
#[test]
fn state_import_and_reset_work_on_s3_and_obey_lease() {
    let workspace = Workspace::new("state-s3");
    let fake = object_doubles::FakeS3::start();
    let bucket = "s3-state-bucket";
    let mut store = runnel_s3::ObjectStore::new(
        bucket.to_owned(),
        runnel_s3::S3StorageClient::loopback(fake.endpoint()).unwrap(),
    )
    .in_prefix("pokeapi/");
    let connection = write_incremental_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {}\n    allow_insecure_loopback: true\n    format: parquet\n",
            fake.endpoint()
        ),
        "output:\n  prefix: pokeapi/\n  write_mode: append\n",
    );
    assert_state_import_and_reset_obey_lease(
        &mut store,
        "s3",
        bucket,
        &connection,
        &workspace.path().join("state.json"),
        &[
            ("AWS_ACCESS_KEY_ID", "test"),
            ("AWS_SECRET_ACCESS_KEY", "test"),
        ],
    );
}

#[cfg(feature = "azure")]
#[test]
fn state_import_and_reset_work_on_azure_blob_and_obey_lease() {
    let workspace = Workspace::new("state-azure");
    let fake = object_doubles::FakeAzureBlob::start();
    let account = "devacct";
    let container = "az-state-container";
    let connection = write_incremental_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: {account}\n    container: {container}\n    endpoint: {}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{AZURE_KEY_ENV}\n",
            fake.endpoint()
        ),
        "output:\n  prefix: pokeapi/\n  write_mode: append\n",
    );
    register_all();
    let loaded =
        runnel_core::load_connection(&connection, runnel_core::LoadScope::Selected, None).unwrap();
    struct FixedSecret(&'static str);
    impl runnel_core::execution::SecretPort for FixedSecret {
        fn access(
            &mut self,
            _: &str,
            _: Duration,
        ) -> Result<runnel_core::execution::SecretValue, runnel_core::execution::ExecutionError>
        {
            Ok(runnel_core::execution::SecretValue {
                value: self.0.to_owned(),
                version: "1".to_owned(),
            })
        }
    }
    let mut fixed = FixedSecret(AZURE_KEY_VALUE);
    let mut store =
        runnel_core::destinations::open_control(runnel_core::destinations::ControlRequest {
            loaded: &loaded,
            secrets: &mut fixed,
            configured_bucket: None,
            access: runnel_core::destinations::ControlAccess::ReadWrite,
        })
        .unwrap()
        .unwrap();
    assert_state_import_and_reset_obey_lease(
        &mut store,
        "azure_blob",
        container,
        &connection,
        &workspace.path().join("state.json"),
        &[(AZURE_KEY_ENV, AZURE_KEY_VALUE)],
    );
}

#[cfg(feature = "gcs")]
#[test]
fn state_import_and_reset_work_on_gcs_and_obey_lease() {
    let workspace = Workspace::new("state-gcs");
    let fake = fake_gcs::FakeGcs::start();
    let bucket = "gcs-state-bucket";
    let mut store = runnel_gcs::GcsObjectStore::new(
        bucket.to_owned(),
        runnel_gcs_client::GoogleStorageClient::loopback(&fake.endpoint()).unwrap(),
    )
    .in_prefix("pokeapi/");
    let connection = write_incremental_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: gcs\n  config:\n    bucket: {bucket}\n    format: parquet\n"
        ),
        "output:\n  prefix: pokeapi/\n  write_mode: append\n",
    );
    assert_state_import_and_reset_obey_lease(
        &mut store,
        "gcs",
        bucket,
        &connection,
        &workspace.path().join("state.json"),
        &[("RUNNEL_GCS_LOOPBACK_ENDPOINT", &fake.endpoint())],
    );
}

#[cfg(feature = "bigquery")]
#[test]
fn state_import_and_reset_work_on_bigquery_and_obey_lease() {
    let workspace = Workspace::new("state-bigquery");
    let fake = fake_gcs::FakeGcs::start();
    let control_bucket = "bq-state-control";
    let mut store = runnel_gcs::GcsObjectStore::new(
        control_bucket.to_owned(),
        runnel_gcs_client::GoogleStorageClient::loopback(&fake.endpoint()).unwrap(),
    );
    let connection = write_incremental_connection(
        &workspace,
        "destination:\n  manifest: bigquery\n  config:\n    project_id: demo-project\n    dataset_id: analytics\n    location: US\n",
        "output:\n  table_prefix: runnel\n  write_mode: append\n",
    );
    assert_state_import_and_reset_obey_lease(
        &mut store,
        "bigquery",
        "",
        &connection,
        &workspace.path().join("state.json"),
        &[
            ("RUNNEL_CONTROL_BUCKET", control_bucket),
            ("RUNNEL_GCS_LOOPBACK_ENDPOINT", &fake.endpoint()),
        ],
    );
}

#[cfg(feature = "databricks")]
#[test]
fn state_import_and_reset_work_on_databricks_and_obey_lease() {
    let workspace = Workspace::new("state-databricks");
    let fake = fake_gcs::FakeGcs::start();
    let control_bucket = "dbx-state-control";
    let mut store = runnel_gcs::GcsObjectStore::new(
        control_bucket.to_owned(),
        runnel_gcs_client::GoogleStorageClient::loopback(&fake.endpoint()).unwrap(),
    );
    let connection = write_incremental_connection(
        &workspace,
        "destination:\n  manifest: databricks\n  config:\n    host: https://dbc-1234.cloud.databricks.com\n    warehouse_id: abcdef0123456789\n    catalog: main\n    target_schema: analytics\n    staging_bucket: dbx-staging-bucket\n    staging_prefix: stage\n  secrets:\n    pat_secret: env:DBX_TOKEN\n",
        "output:\n  table_prefix: runnel\n  write_mode: append\n",
    );
    assert_state_import_and_reset_obey_lease(
        &mut store,
        "databricks",
        "",
        &connection,
        &workspace.path().join("state.json"),
        &[
            ("RUNNEL_CONTROL_BUCKET", control_bucket),
            ("RUNNEL_GCS_LOOPBACK_ENDPOINT", &fake.endpoint()),
        ],
    );
}

#[cfg(feature = "databricks")]
#[test]
fn status_reads_a_databricks_destination_through_connection() {
    let workspace = Workspace::new("status-databricks");
    let fake = fake_gcs::FakeGcs::start();
    let control_bucket = "dbx-ops-control";
    let mut store = runnel_gcs::GcsObjectStore::new(
        control_bucket.to_owned(),
        runnel_gcs_client::GoogleStorageClient::loopback(&fake.endpoint()).unwrap(),
    );
    let connection = write_connection(
        &workspace,
        "destination:\n  manifest: databricks\n  config:\n    host: https://dbc-1234.cloud.databricks.com\n    warehouse_id: abcdef0123456789\n    catalog: main\n    target_schema: analytics\n    staging_bucket: dbx-staging-bucket\n    staging_prefix: stage\n  secrets:\n    pat_secret: env:DBX_TOKEN\n",
        "output:\n  table_prefix: runnel\n  write_mode: overwrite\n",
    );
    assert_pending_then_terminal(
        &mut store,
        "databricks",
        "",
        &connection,
        &[
            ("RUNNEL_CONTROL_BUCKET", control_bucket),
            ("RUNNEL_GCS_LOOPBACK_ENDPOINT", &fake.endpoint()),
        ],
    );
}

#[cfg(feature = "postgres-destination")]
#[test]
#[ignore = "needs a disposable PostgreSQL container (RUNNEL_TEST_PG_PORT and RUNNEL_TEST_PG_PASSWORD)"]
fn status_and_state_work_on_postgres_and_obey_lease() {
    let port = std::env::var("RUNNEL_TEST_PG_PORT").expect("RUNNEL_TEST_PG_PORT");
    let password = std::env::var("RUNNEL_TEST_PG_PASSWORD").expect("RUNNEL_TEST_PG_PASSWORD");
    let workspace = Workspace::new("live-postgres");
    let schema = format!("ops_pg_{}", std::process::id());
    let connection = write_incremental_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: postgres\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: postgres\n    username: postgres\n    ssl_mode: disable\n    target_schema: {schema}\n  secrets:\n    password_secret: env:RUNNEL_TEST_PG_PASSWORD\n"
        ),
        "output:\n  table_prefix: runnel\n  write_mode: append\n",
    );
    let state_file = workspace.path().join("state.json");
    let envs = [("RUNNEL_TEST_PG_PASSWORD", password.as_str())];
    register_all();
    let loaded =
        runnel_core::load_connection(&connection, runnel_core::LoadScope::Selected, None).unwrap();
    let mut env_secrets = runnel_runtime::composition::LazySecrets::default();
    // 1. State import creates the schema/control table and seeds the cursor.
    let imported = runnel_state_import(&connection, &state_file, &envs);
    assert_eq!(
        imported.status.code(),
        Some(0),
        "{}{}",
        String::from_utf8_lossy(&imported.stdout),
        String::from_utf8_lossy(&imported.stderr)
    );
    let mut store =
        runnel_core::destinations::open_control(runnel_core::destinations::ControlRequest {
            loaded: &loaded,
            secrets: &mut env_secrets,
            configured_bucket: None,
            access: runnel_core::destinations::ControlAccess::ReadWrite,
        })
        .unwrap()
        .unwrap();
    // 2. Claim lease -> status shows pending, reset and import refused with connection_active.
    let fence = claim_lease(&mut store, "postgres", "");
    let (pending_out, pending_val) = runnel_status(&connection, &envs);
    assert_eq!(pending_out.status.code(), Some(0), "{pending_val}");
    assert_eq!(pending_val["state"], "pending");
    let reset_held = runnel_state_reset(&connection, "items", &envs);
    assert_eq!(reset_held.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&reset_held.stderr).contains("connection_active"));
    let import_held = runnel_state_import(&connection, &state_file, &envs);
    assert_eq!(import_held.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&import_held.stderr).contains("connection_active"));
    // 3. Finish run -> status shows failed, reset clears the cursor.
    finish_run(&mut store, fence);
    let (done_out, done_val) = runnel_status(&connection, &envs);
    assert_eq!(done_out.status.code(), Some(0), "{done_val}");
    assert_eq!(done_val["state"], "failed");
    let reset_ok = runnel_state_reset(&connection, "items", &envs);
    assert_eq!(reset_ok.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&reset_ok.stdout).contains("Cleared cursor checkpoint: yes."));
}

#[cfg(feature = "mysql")]
#[test]
#[ignore = "needs a disposable MySQL container (RUNNEL_TEST_MYSQL_PORT and RUNNEL_TEST_MYSQL_PASSWORD)"]
fn status_and_state_work_on_mysql_and_obey_lease() {
    let port = std::env::var("RUNNEL_TEST_MYSQL_PORT").expect("RUNNEL_TEST_MYSQL_PORT");
    let password = std::env::var("RUNNEL_TEST_MYSQL_PASSWORD").expect("RUNNEL_TEST_MYSQL_PASSWORD");
    let database =
        std::env::var("RUNNEL_TEST_MYSQL_DATABASE").unwrap_or_else(|_| "runnel_test".into());
    let workspace = Workspace::new("live-mysql");
    let connection = write_incremental_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: mysql\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: {database}\n    user: root\n    allow_plain_loopback: true\n  secrets:\n    password_secret: env:RUNNEL_TEST_MYSQL_PASSWORD\n"
        ),
        "output:\n  table_prefix: runnel\n  write_mode: append\n",
    );
    let state_file = workspace.path().join("state.json");
    let envs = [("RUNNEL_TEST_MYSQL_PASSWORD", password.as_str())];
    register_all();
    let loaded =
        runnel_core::load_connection(&connection, runnel_core::LoadScope::Selected, None).unwrap();
    let mut env_secrets = runnel_runtime::composition::LazySecrets::default();
    let imported = runnel_state_import(&connection, &state_file, &envs);
    assert_eq!(
        imported.status.code(),
        Some(0),
        "{}{}",
        String::from_utf8_lossy(&imported.stdout),
        String::from_utf8_lossy(&imported.stderr)
    );
    let mut store =
        runnel_core::destinations::open_control(runnel_core::destinations::ControlRequest {
            loaded: &loaded,
            secrets: &mut env_secrets,
            configured_bucket: None,
            access: runnel_core::destinations::ControlAccess::ReadWrite,
        })
        .unwrap()
        .unwrap();
    let fence = claim_lease(&mut store, "mysql", "");
    let (pending_out, pending_val) = runnel_status(&connection, &envs);
    assert_eq!(pending_out.status.code(), Some(0), "{pending_val}");
    assert_eq!(pending_val["state"], "pending");
    let reset_held = runnel_state_reset(&connection, "items", &envs);
    assert_eq!(reset_held.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&reset_held.stderr).contains("connection_active"));
    let import_held = runnel_state_import(&connection, &state_file, &envs);
    assert_eq!(import_held.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&import_held.stderr).contains("connection_active"));
    finish_run(&mut store, fence);
    let (done_out, done_val) = runnel_status(&connection, &envs);
    assert_eq!(done_out.status.code(), Some(0), "{done_val}");
    assert_eq!(done_val["state"], "failed");
    let reset_ok = runnel_state_reset(&connection, "items", &envs);
    assert_eq!(reset_ok.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&reset_ok.stdout).contains("Cleared cursor checkpoint: yes."));
}

#[cfg(feature = "mssql")]
#[test]
#[ignore = "needs a disposable SQL Server container (RUNNEL_TEST_MSSQL_PORT and RUNNEL_TEST_MSSQL_PASSWORD)"]
fn status_and_state_work_on_mssql_and_obey_lease() {
    let port = std::env::var("RUNNEL_TEST_MSSQL_PORT").expect("RUNNEL_TEST_MSSQL_PORT");
    let password = std::env::var("RUNNEL_TEST_MSSQL_PASSWORD").expect("RUNNEL_TEST_MSSQL_PASSWORD");
    let workspace = Workspace::new("live-mssql");
    let schema = format!("ops_mssql_{}", std::process::id());
    let connection = write_incremental_connection(
        &workspace,
        &format!(
            "destination:\n  manifest: mssql\n  config:\n    host: 127.0.0.1\n    port: {port}\n    database: master\n    username: sa\n    ssl_mode: disable\n    target_schema: {schema}\n  secrets:\n    password_secret: env:RUNNEL_TEST_MSSQL_PASSWORD\n"
        ),
        "output:\n  table_prefix: runnel\n  write_mode: append\n",
    );
    let state_file = workspace.path().join("state.json");
    let envs = [("RUNNEL_TEST_MSSQL_PASSWORD", password.as_str())];
    register_all();
    let loaded =
        runnel_core::load_connection(&connection, runnel_core::LoadScope::Selected, None).unwrap();
    let mut env_secrets = runnel_runtime::composition::LazySecrets::default();
    let imported = runnel_state_import(&connection, &state_file, &envs);
    assert_eq!(
        imported.status.code(),
        Some(0),
        "{}{}",
        String::from_utf8_lossy(&imported.stdout),
        String::from_utf8_lossy(&imported.stderr)
    );
    let mut store =
        runnel_core::destinations::open_control(runnel_core::destinations::ControlRequest {
            loaded: &loaded,
            secrets: &mut env_secrets,
            configured_bucket: None,
            access: runnel_core::destinations::ControlAccess::ReadWrite,
        })
        .unwrap()
        .unwrap();
    let fence = claim_lease(&mut store, "mssql", "");
    let (pending_out, pending_val) = runnel_status(&connection, &envs);
    assert_eq!(pending_out.status.code(), Some(0), "{pending_val}");
    assert_eq!(pending_val["state"], "pending");
    let reset_held = runnel_state_reset(&connection, "items", &envs);
    assert_eq!(reset_held.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&reset_held.stderr).contains("connection_active"));
    let import_held = runnel_state_import(&connection, &state_file, &envs);
    assert_eq!(import_held.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&import_held.stderr).contains("connection_active"));
    finish_run(&mut store, fence);
    let (done_out, done_val) = runnel_status(&connection, &envs);
    assert_eq!(done_out.status.code(), Some(0), "{done_val}");
    assert_eq!(done_val["state"], "failed");
    let reset_ok = runnel_state_reset(&connection, "items", &envs);
    assert_eq!(reset_ok.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&reset_ok.stdout).contains("Cleared cursor checkpoint: yes."));
}
