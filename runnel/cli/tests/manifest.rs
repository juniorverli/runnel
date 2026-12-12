use std::path::Path;
use std::process::{Command, Output};

use serde_json::Value;

fn import(input: &Path, options: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["manifest", "import", "--from", "airbyte"])
        .arg(input)
        .args(options)
        .output()
        .unwrap()
}

/// A manifest in the format the importer converts, written for these tests.
fn foreign() -> &'static Path {
    Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/import/creatures/manifest.yaml"
    ))
}

#[test]
fn manifest_import_writes_a_manifest_to_stdout() {
    let output = import(foreign(), &[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    let manifest: Value = serde_saphyr::from_slice(&output.stdout).unwrap();
    assert_eq!(manifest["api_version"], "runnel/v1");
    assert_eq!(manifest["kind"], "manifest");
    assert_eq!(manifest["streams"][0]["name"], "creatures");
    assert_eq!(manifest["streams"][0]["pagination"]["type"], "offset");
}

#[test]
fn manifest_import_writes_file_and_reports_on_stderr() {
    let directory = std::env::temp_dir().join(format!("runnel-import-{}", uuid::Uuid::new_v4()));
    let path = directory.join("native.yaml");
    let output = import(
        foreign(),
        &["--out", path.to_str().unwrap(), "--report-json"],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stdout.is_empty());
    let native = runnel_core::read_document_value(&path, "source").unwrap();
    let report: Value = serde_json::from_slice(&output.stderr).unwrap();
    std::fs::remove_dir_all(directory).unwrap();
    assert_eq!(native["kind"], "manifest");
    assert_eq!(report["status"], "ok");
    assert_eq!(report["streams"], 1);
}

#[test]
fn manifest_import_reports_unsupported_components_without_writing() {
    let directory = std::env::temp_dir().join(format!("runnel-import-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let source = directory.join("airbyte.yaml");
    let destination = directory.join("native.yaml");
    std::fs::write(&source, "type: DeclarativeSource\nversion: 0.1.0\nstreams:\n  - type: CustomDeclarativeStream\n    name: records\n").unwrap();
    let output = import(
        &source,
        &["-o", destination.to_str().unwrap(), "--report-json"],
    );
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(!destination.exists());
    let report: Value = serde_json::from_slice(&output.stderr).unwrap();
    std::fs::remove_dir_all(directory).unwrap();
    assert_eq!(report["diagnostics"][0]["code"], "RNL-IMPORT-UNSUPPORTED");
    assert_eq!(report["diagnostics"][0]["path"], "/streams/0/type");
}

#[test]
fn manifest_import_embeds_bundled_schemas_when_writing_to_another_directory() {
    let directory = std::env::temp_dir().join(format!("runnel-import-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let source = directory.join("airbyte.json");
    let destination = directory.join("subdirectory/native.yaml");
    let mut airbyte = runnel_core::read_document_value(foreign(), "source").unwrap();
    let schema = airbyte["streams"][0]["schema_loader"]["schema"].take();
    airbyte["streams"][0]["schema_loader"] = serde_json::json!({
        "type": "JsonFileSchemaLoader",
        "file_path": "creatures.schema.json",
    });
    std::fs::write(directory.join("creatures.schema.json"), schema.to_string()).unwrap();
    std::fs::write(&source, airbyte.to_string()).unwrap();
    let output = import(&source, &["-o", destination.to_str().unwrap()]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let native = runnel_core::read_document_value(&destination, "source").unwrap();
    std::fs::remove_dir_all(directory).unwrap();
    assert_eq!(native["streams"][0]["schema"], schema);
}

fn imported_id(input: &Path, options: &[&str]) -> Value {
    let output = import(input, options);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let manifest: Value = serde_saphyr::from_slice(&output.stdout).unwrap();
    manifest["id"].clone()
}

#[test]
fn manifest_import_names_the_manifest_after_its_directory_file_or_id_option() {
    // `creatures/manifest.yaml`: the file name says nothing, so the directory names it.
    assert_eq!(imported_id(foreign(), &[]), "creatures");
    assert_eq!(
        imported_id(foreign(), &["--id", "creatures-api"]),
        "creatures-api"
    );

    let directory = std::env::temp_dir().join(format!("runnel-import-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    let named = directory.join("beasts.yaml");
    std::fs::copy(foreign(), &named).unwrap();
    assert_eq!(imported_id(&named, &[]), "beasts");

    // Neither the file nor its directory names the manifest: the import asks for `--id`.
    let nameless = directory.join("manifest");
    std::fs::create_dir(&nameless).unwrap();
    let nameless = nameless.join("manifest.yaml");
    std::fs::copy(foreign(), &nameless).unwrap();
    let output = import(&nameless, &[]);
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("RNL-IMPORT-ID-REQUIRED"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(imported_id(&nameless, &["--id", "creatures"]), "creatures");
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn manifest_import_refuses_an_id_the_manifest_schema_does_not_accept() {
    for id in ["Manifest", "9lives", "has space", ""] {
        let output = import(foreign(), &["--id", id]);
        assert_eq!(output.status.code(), Some(64), "{id:?}");
        assert!(output.stdout.is_empty(), "{id:?}");
    }
}

#[test]
fn state_import_requires_the_format_of_the_state_file() {
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["state", "import", "--dry-run", "--state-file", "state.json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(64));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("--from"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}
