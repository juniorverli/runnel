#![cfg(all(feature = "http", feature = "localfs"))]

use std::{fs, path::PathBuf, process::Command};

struct Workspace(PathBuf);

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn validates_imported_native_manifest() {
    const MANIFEST_ID: &str = "creatures";
    let root = std::env::temp_dir().join(format!("runnel-native-{}", uuid::Uuid::new_v4()));
    // The working directory is the `connections` folder of a bundle, beside its `manifests`.
    fs::create_dir_all(root.join("connections")).unwrap();
    fs::create_dir_all(root.join("manifests").join(MANIFEST_ID)).unwrap();
    let workspace = Workspace(root.join("connections"));
    let store = std::path::absolute(workspace.0.join("raw")).unwrap();
    let store_yaml = serde_json::to_string(store.to_str().unwrap()).unwrap();

    let input = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/import/creatures/manifest.yaml");
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .current_dir(&workspace.0)
        .args(["manifest", "import", "--from", "airbyte"])
        .arg(input)
        .args(["--out", "../manifests/creatures/manifest.yaml"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "runnel manifest import\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    fs::write(
        workspace.0.join("connection.yaml"),
        format!(
            "api_version: runnel/v1
kind: connection
id: creatures
source:
  manifest: creatures
destination:
  manifest: local
  config:
    path: {store_yaml}
    format: avro
output:
  write_mode: append
  schema: {{type: object, additionalProperties: true}}
streams:
  - name: creatures
    sync_mode: full_refresh
"
        ),
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .current_dir(&workspace.0)
        .args(["validate", "--connection", "connection.yaml"])
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "runnel validate\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn validates_and_inspects_native_manifest_with_a_local_destination() {
    const MANIFEST_ID: &str = "native-items";
    let root = std::env::temp_dir().join(format!("runnel-native-{}", uuid::Uuid::new_v4()));
    // The working directory is the `connections` folder of a bundle, beside its `manifests`.
    fs::create_dir_all(root.join("connections")).unwrap();
    fs::create_dir_all(root.join("manifests").join(MANIFEST_ID)).unwrap();
    let workspace = Workspace(root.join("connections"));
    let store = std::path::absolute(workspace.0.join("raw")).unwrap();
    let store_yaml = serde_json::to_string(store.to_str().unwrap()).unwrap();

    fs::write(
        workspace.0.join("../manifests/native-items/manifest.yaml"),
        "api_version: runnel/v1
kind: manifest
id: native-items
version: 1.0.0
base_url: https://example.invalid/
streams:
  - name: items
    path: items
    method: GET
    records_path: []
    schema: {type: object}
",
    )
    .unwrap();
    fs::write(
        workspace.0.join("connection.yaml"),
        format!(
            "api_version: runnel/v1
kind: connection
id: native-items
source:
  manifest: native-items
destination:
  manifest: local
  config:
    path: {store_yaml}
    format: avro
output:
  write_mode: append
  schema: {{type: object, additionalProperties: true}}
streams:
  - name: items
    sync_mode: full_refresh
"
        ),
    )
    .unwrap();

    for (args, expected) in [
        (
            ["validate", "--connection", "connection.yaml"],
            "Connection is valid (1 selected stream(s)).",
        ),
        (
            [
                "inspect",
                "--file",
                "../manifests/native-items/manifest.yaml",
            ],
            "kind: manifest\nstreams: 1\n  - items",
        ),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .current_dir(&workspace.0)
            .args(args)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{args:?}\n{stdout}\n{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(stdout.contains(expected), "{args:?}\n{stdout}");
    }
}
