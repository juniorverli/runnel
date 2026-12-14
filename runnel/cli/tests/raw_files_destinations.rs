//! Raw-file landing and the destination adapters (slice 3 of the raw-files design): the real adapters
//! of this build, behind `runnel validate`, refuse a pipeline whose stream lands files unless the
//! adapter can hold them. Nothing here downloads a file or touches a network.
#![cfg(all(
    feature = "http",
    any(
        feature = "gcs",
        feature = "localfs",
        feature = "bigquery",
        feature = "duckdb",
        feature = "iceberg"
    )
))]
#[cfg(any(feature = "bigquery", feature = "duckdb", feature = "iceberg"))]
use serde_json::Value;
#[path = "support/native.rs"]
mod native;
use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::atomic::{AtomicUsize, Ordering},
};

/// The diagnostic code of a refused files stream, and the reason its message starts with.
#[cfg(any(feature = "bigquery", feature = "duckdb", feature = "iceberg"))]
const REFUSAL_CODE: &str = "RNL-FILES-UNSUPPORTED-DESTINATION";
#[cfg(any(feature = "bigquery", feature = "duckdb", feature = "iceberg"))]
const REFUSAL_REASON: &str = "files_unsupported_destination";
/// The destination block of the shared fixture, which each case replaces with its own.
const FIXTURE_DESTINATION: &str = "destination:\n  manifest: gcs\n  config:\n    bucket: replace-with-your-bucket\n    format: parquet\n";

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// A copy of the shared raw-files bundle whose destination block is replaced.
struct Fixture(PathBuf);

impl Fixture {
    fn new(destination: &str) -> Self {
        let dir = std::env::temp_dir().join(format!(
            "runnel-raw-files-{}-{}-{}",
            std::process::id(),
            module_path!().replace("::", "-"),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(dir.join("manifests/memos")).unwrap();
        fs::create_dir_all(dir.join("pipelines")).unwrap();
        let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("../core/tests/fixtures/raw-files");
        fs::write(
            dir.join("manifests/memos/manifest.yaml"),
            native::native_text(
                &fs::read_to_string(source.join("manifests/memos/manifest.yaml")).unwrap(),
            ),
        )
        .unwrap();
        let destination = destination.replace("{dir}", dir.to_str().unwrap());
        // The fixture's pipeline writes under `output.prefix`; a table destination takes a
        // table prefix there instead.
        let pipeline =
            fs::read_to_string(source.join("pipelines/survey-memos-example/pipeline.yaml"))
                .unwrap();
        assert!(pipeline.contains(FIXTURE_DESTINATION));
        assert!(pipeline.contains("  prefix: survey_memos/\n"));
        let mut pipeline = pipeline.replace(FIXTURE_DESTINATION, &destination);
        if destination_takes_tables(&destination) {
            pipeline = pipeline.replace(
                "  prefix: survey_memos/\n",
                "  table_prefix: survey_memos\n",
            );
        }
        fs::write(dir.join("pipelines/pipeline.yaml"), pipeline).unwrap();
        Self(dir)
    }

    fn validate(&self) -> Output {
        Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["validate", "--json", "--pipeline"])
            .arg(self.0.join("pipelines/pipeline.yaml"))
            .env_remove("RUNNEL_CONTROL_BUCKET")
            .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
            .output()
            .expect("run the Runnel CLI")
    }
}

/// Whether the destination block writes tables named by `output.table_prefix`.
fn destination_takes_tables(destination: &str) -> bool {
    destination.contains("manifest: bigquery") || destination.contains("manifest: duckdb")
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[cfg(any(feature = "bigquery", feature = "duckdb", feature = "iceberg"))]
fn diagnostics(output: &Output) -> Vec<Value> {
    serde_json::from_slice(&output.stderr).unwrap_or_else(|error| {
        panic!(
            "stderr is not a diagnostic list ({error}): {}",
            String::from_utf8_lossy(&output.stderr)
        )
    })
}

#[cfg(any(feature = "bigquery", feature = "duckdb", feature = "iceberg"))]
fn assert_refuses_files(destination: &str) {
    let output = Fixture::new(destination).validate();
    assert!(!output.status.success(), "{destination}: must be refused");
    let found = diagnostics(&output);
    let refusal = found
        .iter()
        .find(|diagnostic| diagnostic["code"] == REFUSAL_CODE)
        .unwrap_or_else(|| panic!("{destination}: no {REFUSAL_CODE} in {found:?}"));
    assert!(
        refusal["message"]
            .as_str()
            .is_some_and(|message| message.starts_with(REFUSAL_REASON)),
        "{refusal}"
    );
}

#[cfg(any(feature = "gcs", feature = "localfs"))]
fn assert_accepts_files(destination: &str) {
    let output = Fixture::new(destination).validate();
    assert!(
        output.status.success(),
        "{destination}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(feature = "gcs")]
const GCS: &str =
    "destination:\n  manifest: gcs\n  config:\n    bucket: example-bucket\n    format: parquet\n";
#[cfg(feature = "localfs")]
const LOCAL: &str =
    "destination:\n  manifest: local\n  config:\n    path: {dir}/out\n    format: parquet\n";
#[cfg(feature = "bigquery")]
const BIGQUERY: &str = "destination:\n  manifest: bigquery\n  config:\n    project_id: example-project\n    dataset_id: example\n    location: US\n";
#[cfg(feature = "duckdb")]
const DUCKDB: &str =
    "destination:\n  manifest: duckdb\n  config:\n    path: {dir}/never-opened.duckdb\n";
#[cfg(feature = "iceberg")]
const ICEBERG: &str = "destination:\n  manifest: gcs\n  config:\n    bucket: example-bucket\n    format: parquet\n    table: iceberg\n    iceberg:\n      catalog: {type: rest, uri: \"https://catalog.example.com/api/catalog\"}\n      namespace: raw\n      table: memos\n";

#[cfg(feature = "gcs")]
#[test]
fn gcs_accepts_a_files_stream() {
    assert_accepts_files(GCS);
}

#[cfg(feature = "localfs")]
#[test]
fn local_accepts_a_files_stream() {
    assert_accepts_files(LOCAL);
}

#[cfg(feature = "bigquery")]
#[test]
fn bigquery_refuses_a_files_stream() {
    assert_refuses_files(BIGQUERY);
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_refuses_a_files_stream() {
    assert_refuses_files(DUCKDB);
}

#[cfg(feature = "iceberg")]
#[test]
fn iceberg_refuses_a_files_stream() {
    assert_refuses_files(ICEBERG);
}
