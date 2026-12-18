//! Builds that leave an adapter out (`--no-default-features --features ...`):
//! configuration that selects the missing adapter fails before any effect,
//! with `RNL-TYPE-NOT-COMPILED` naming the Cargo feature. Every test here
//! compiles only into a build missing the feature it checks; the feature
//! matrix (`dev/scripts/check-features.sh`) runs them.
#![cfg(any(
    all(feature = "http", not(feature = "gcs")),
    all(feature = "http", not(feature = "bigquery")),
    all(feature = "http", not(feature = "postgres-destination")),
    all(feature = "http", not(feature = "mysql")),
    all(not(feature = "http"), feature = "gcs")
))]

use std::fs;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
#[path = "support/project_args.rs"]
mod project_args;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use serde_json::Value;

static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

#[cfg(not(feature = "otel"))]
#[test]
fn a_build_without_otel_ignores_an_otlp_endpoint() {
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args([
            "repair",
            "plan",
            "--stream",
            "unused",
            "--pipeline",
            "missing-observability-test.yaml",
        ])
        .env("OTEL_EXPORTER_OTLP_ENDPOINT", "invalid endpoint")
        .env_remove("OTEL_SDK_DISABLED")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(2));
    assert!(!String::from_utf8_lossy(&output.stderr).contains("runnel_telemetry_"));
}

struct FixtureDir(PathBuf);

impl FixtureDir {
    fn new() -> Self {
        let serial = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("runnel-features-{}-{serial}", std::process::id()));
        fs::create_dir_all(&path).expect("create fixture directory");
        Self(path)
    }

    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join(name);
        fs::write(&path, contents).expect("write fixture");
        path
    }

    fn entries(&self) -> usize {
        fs::read_dir(&self.0).unwrap().count()
    }
}

impl Drop for FixtureDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn repo() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// A project selecting the pokeapi source with a `kind` destination.
fn project(dir: &FixtureDir, kind: &str, destination: &str) -> PathBuf {
    dir.write("destination.yaml", destination);
    dir.write(
        "pipeline.yaml",
        "id: pokeapi-example\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\nconfig:\n  page_size: 200\n",
    );
    dir.write(
        "runnel.yaml",
        &format!(
            "api_version: runnel/v1\nsource:\n  id: pokeapi\n  manifest: {}\npipeline: pipeline.yaml\ndestination:\n  type: {kind}\n  config: destination.yaml\n",
            repo().join("sources/pokeapi/0.1.0/manifest.yaml").display(),
        ),
    )
}

fn runnel(args: &[&str], project: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .args(project_args::triple(project))
        .env_remove("RUNNEL_LOCAL_SECRETS_FILE")
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
        .output()
        .expect("run the Runnel CLI")
}

/// Start `runnel serve` for `project` and wait at most ten seconds for it to
/// exit; a Service that starts serving is killed and fails the test.
fn serve(project: &Path) -> (Option<i32>, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["serve", "--bind", "127.0.0.1", "--port", "0"])
        .args(project_args::triple(project))
        .env_remove("RUNNEL_LOCAL_SECRETS_FILE")
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("start the Service");
    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().expect("poll the Service") {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("runnel serve did not exit within 10 seconds");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut stderr = String::new();
    child
        .stderr
        .take()
        .expect("stderr is piped")
        .read_to_string(&mut stderr)
        .expect("read the Service stderr");
    (status.code(), stderr)
}

/// `runnel serve` refuses to start, printing its configuration message first
/// and then the not-compiled diagnostic.
fn assert_serve_rejects(project: &Path, message: &str) {
    let (code, stderr) = serve(project);
    assert_eq!(code, Some(2), "{stderr}");
    let mut lines = stderr.lines();
    assert_eq!(lines.next(), Some("runnel serve configuration is invalid"));
    let diagnostic = lines.next().unwrap_or_default();
    assert!(
        diagnostic.starts_with("RNL-TYPE-NOT-COMPILED ") && diagnostic.contains(message),
        "{stderr}"
    );
}

/// The one diagnostic a validation failure reports on stderr.
fn single_diagnostic(diagnostics: &Value) -> &Value {
    let diagnostics = diagnostics.as_array().expect("diagnostics array");
    assert_eq!(diagnostics.len(), 1, "{diagnostics:?}");
    &diagnostics[0]
}

/// Validation, every execution command, and the Service reject a project
/// whose destination this build left out, before any effect: nothing on
/// stdout, no lifecycle log, no file written.
#[cfg(all(
    feature = "http",
    any(
        not(feature = "gcs"),
        not(feature = "bigquery"),
        not(feature = "postgres-destination"),
        not(feature = "mysql")
    )
))]
fn assert_destination_not_compiled(kind: &str, feature: &str, destination: &str) {
    let dir = FixtureDir::new();
    let project = project(&dir, kind, destination);
    let entries = dir.entries();
    let message = format!(
        "Destination type {kind} is not compiled into this build; rebuild with the Cargo feature `{feature}`."
    );

    for command in ["validate", "dry-run", "check"] {
        let output = runnel(&[command, "--json"], &project);
        assert_eq!(output.status.code(), Some(2), "{command}");
        assert!(output.stdout.is_empty(), "{command}");
        let diagnostics: Value = serde_json::from_slice(&output.stderr).unwrap();
        let diagnostic = single_diagnostic(&diagnostics);
        assert_eq!(diagnostic["code"], "RNL-TYPE-NOT-COMPILED", "{command}");
        assert_eq!(diagnostic["path"], "/destination/manifest", "{command}");
        assert_eq!(diagnostic["message"], message.as_str(), "{command}");
    }

    let run = runnel(&["run", "--json"], &project);
    assert_eq!(run.status.code(), Some(2));
    let stderr = String::from_utf8(run.stderr).unwrap();
    assert!(
        stderr.starts_with("configuration_invalid\n"),
        "no lifecycle event: {stderr}"
    );
    let error: Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!(error["code"], "configuration_invalid");
    assert!(error.get("run_id").is_none());
    let diagnostic = single_diagnostic(&error["diagnostics"]);
    assert_eq!(diagnostic["code"], "RNL-TYPE-NOT-COMPILED");
    assert_eq!(diagnostic["message"], message.as_str());

    assert_serve_rejects(&project, &message);

    assert_eq!(dir.entries(), entries, "no file was written");
}

#[cfg(all(not(feature = "bigquery"), feature = "http"))]
#[test]
fn bigquery_selected_without_its_feature_fails_validation_before_any_effect() {
    assert_destination_not_compiled(
        "bigquery",
        "bigquery",
        "type: bigquery\nproject_id: demo-project\ndataset_id: analytics\nlocation: US\ntable_prefix: runnel\nwrite_mode: append\nschema: {type: object}\n",
    );
}

#[cfg(all(not(feature = "postgres-destination"), feature = "http"))]
#[test]
fn postgres_selected_without_its_feature_fails_validation_before_any_effect() {
    assert_destination_not_compiled(
        "postgres",
        "postgres-destination",
        "type: postgres\nhost: db.example.test\ndatabase: analytics\nusername: loader\npassword_secret: env:EXAMPLE_PASSWORD\nwrite_mode: append\nschema: {type: object}\n",
    );
}

#[cfg(all(not(feature = "mysql"), feature = "http"))]
#[test]
fn mysql_selected_without_its_feature_fails_validation_before_any_effect() {
    assert_destination_not_compiled(
        "mysql",
        "mysql",
        "type: mysql\nhost: db.example.test\ndatabase: analytics\nuser: loader\npassword_secret: env:EXAMPLE_PASSWORD\nwrite_mode: append\nschema: {type: object}\n",
    );
}

#[cfg(all(not(feature = "gcs"), feature = "http"))]
#[test]
fn gcs_selected_without_its_feature_fails_validation_before_any_effect() {
    assert_destination_not_compiled(
        "gcs",
        "gcs",
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema: {type: object}\n",
    );
}

/// Without `http`, every declarative source fails validation, in `validate`
/// and in every command that exercises the source, before any effect.
#[cfg(all(not(feature = "http"), feature = "gcs"))]
#[test]
fn declarative_source_without_http_fails_validation_before_any_effect() {
    let dir = FixtureDir::new();
    let project = project(
        &dir,
        "gcs",
        "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\nschema: {type: object}\n",
    );
    let entries = dir.entries();
    let message = "The api source type is not compiled into this build; rebuild with the Cargo feature `http`.";

    for command in ["validate", "dry-run", "check"] {
        let output = runnel(&[command, "--json"], &project);
        assert_eq!(output.status.code(), Some(2), "{command}");
        assert!(output.stdout.is_empty(), "{command}");
        let diagnostics: Value = serde_json::from_slice(&output.stderr).unwrap();
        let diagnostic = single_diagnostic(&diagnostics);
        assert_eq!(diagnostic["code"], "RNL-TYPE-NOT-COMPILED", "{command}");
        assert_eq!(diagnostic["document"], "pipeline", "{command}");
        assert_eq!(diagnostic["path"], "/source/manifest", "{command}");
        assert_eq!(diagnostic["message"], message, "{command}");
    }

    let run = runnel(&["run", "--json"], &project);
    assert_eq!(run.status.code(), Some(2));
    let stderr = String::from_utf8(run.stderr).unwrap();
    assert!(
        stderr.starts_with("configuration_invalid\n"),
        "no lifecycle event: {stderr}"
    );
    let error: Value = serde_json::from_slice(&run.stdout).unwrap();
    assert_eq!(error["code"], "configuration_invalid");
    assert!(error.get("run_id").is_none());
    let diagnostic = single_diagnostic(&error["diagnostics"]);
    assert_eq!(diagnostic["code"], "RNL-TYPE-NOT-COMPILED");
    assert_eq!(diagnostic["document"], "pipeline");
    assert_eq!(diagnostic["path"], "/source/manifest");
    assert_eq!(diagnostic["message"], message);

    assert_serve_rejects(&project, message);

    assert_eq!(dir.entries(), entries, "no file was written");
}
