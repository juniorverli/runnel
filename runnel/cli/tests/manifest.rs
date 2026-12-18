//! `runnel manifest import`: where the manifest it derives goes, what names it and which names it
//! refuses. The only format it reads is an OpenAPI 3 document.
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::Value;

fn import(input: &Path, options: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["manifest", "import", "--from", "openapi"])
        .arg(input)
        .args(options)
        .output()
        .unwrap()
}

fn temp_dir(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("runnel-import-{label}-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// An OpenAPI 3 document of one listing operation, written to `dir/name`.
fn spec(dir: &Path, name: &str) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(
        &path,
        serde_json::json!({
            "openapi": "3.0.3",
            "info": { "title": "Creatures", "version": "1.0.0" },
            "servers": [{ "url": "https://api.example.com/v1" }],
            "components": {
                "securitySchemes": { "bearerAuth": { "type": "http", "scheme": "bearer" } },
                "schemas": {
                    "Creature": {
                        "type": "object",
                        "properties": { "id": { "type": "string" }, "name": { "type": "string" } }
                    }
                }
            },
            "paths": {
                "/creatures": {
                    "get": {
                        "responses": {
                            "200": {
                                "description": "ok",
                                "content": {
                                    "application/json": {
                                        "schema": {
                                            "type": "object",
                                            "properties": {
                                                "data": {
                                                    "type": "array",
                                                    "items": { "$ref": "#/components/schemas/Creature" }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        })
        .to_string(),
    )
    .unwrap();
    path
}

#[test]
fn manifest_import_writes_a_manifest_to_stdout() {
    let dir = temp_dir("stdout");
    let output = import(&spec(&dir, "creatures.json"), &[]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let manifest: Value = serde_saphyr::from_slice(&output.stdout).unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(manifest["api_version"], "runnel/v1");
    assert_eq!(manifest["kind"], "manifest");
    assert_eq!(manifest["streams"][0]["name"], "creatures");
}

#[test]
fn manifest_import_writes_file_and_reports_on_stderr() {
    let dir = temp_dir("file");
    let path = dir.join("subdirectory/native.yaml");
    let output = import(
        &spec(&dir, "creatures.json"),
        &["--out", path.to_str().unwrap(), "--report-json"],
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stdout.is_empty());
    let native = runnel_core::read_document_value(&path, "source").unwrap();
    // The report is the last line of stderr: the gaps of the draft come before it, one per line.
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    let report: Value = serde_json::from_str(stderr.lines().last().unwrap()).unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(native["kind"], "manifest");
    assert_eq!(report["status"], "ok");
    assert_eq!(report["id"], "creatures");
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
fn manifest_import_names_the_manifest_after_its_file_or_id_option() {
    let dir = temp_dir("names");
    // The file name says what the manifest is called, lowercased and with spaces made hyphens.
    assert_eq!(imported_id(&spec(&dir, "creatures.json"), &[]), "creatures");
    assert_eq!(
        imported_id(&spec(&dir, "Beast Catalog.json"), &[]),
        "beast-catalog"
    );
    assert_eq!(
        imported_id(&spec(&dir, "creatures.json"), &["--id", "creatures-api"]),
        "creatures-api"
    );

    // A file name that leaves nothing to name the manifest by: the import refuses and writes
    // nothing, and `--id` names it.
    let nameless = spec(&dir, "---.json");
    let output = import(&nameless, &[]);
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("valid source id"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(imported_id(&nameless, &["--id", "creatures"]), "creatures");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn manifest_import_refuses_an_id_the_manifest_schema_does_not_accept() {
    let dir = temp_dir("bad-id");
    let input = spec(&dir, "creatures.json");
    for id in ["Manifest", "9lives", "has space", ""] {
        let output = import(&input, &["--id", id]);
        assert_eq!(output.status.code(), Some(64), "{id:?}");
        assert!(output.stdout.is_empty(), "{id:?}");
    }
    std::fs::remove_dir_all(dir).unwrap();
}
