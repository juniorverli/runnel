//! The whole binary around the loader of the Connection document: `runnel validate` accepts the
//! fixture bundles of the repository and refuses a file of the retired three-document form with
//! the diagnostic that says what to do.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
#![cfg(all(feature = "gcs", feature = "http"))]

use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("runnel-identity-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn validate(connection: &Path) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["validate", "--json", "--connection"])
        .arg(connection)
        .output()
        .expect("run the Runnel CLI")
}

/// The report of a successful validation without the two digests of the documents as written, or
/// the exit code and diagnostic codes of a refused one.
fn outcome(output: &Output) -> Value {
    if output.status.success() {
        let mut report: Value = serde_json::from_slice(&output.stdout).expect("a JSON report");
        for digest in ["connection_sha256", "destination_sha256"] {
            report.as_object_mut().unwrap().remove(digest);
        }
        return report;
    }
    let codes: Vec<String> = serde_json::from_slice::<Value>(&output.stderr)
        .ok()
        .and_then(|diagnostics| {
            diagnostics.as_array().map(|list| {
                list.iter()
                    .filter_map(|d| d["code"].as_str().map(str::to_owned))
                    .collect()
            })
        })
        .unwrap_or_else(|| vec![String::from_utf8_lossy(&output.stderr).into_owned()]);
    serde_json::json!({"exit": output.status.code(), "codes": codes})
}

#[test]
fn validate_accepts_the_fixture_bundles() {
    let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../core/tests/fixtures");
    for connection in [
        "pokeapi/connections/pokeapi-example/connection.yaml",
        "pokeapi/connections/pokeapi-second/connection.yaml",
    ] {
        let result = outcome(&validate(&fixtures.join(connection)));
        assert!(result.get("exit").is_none(), "{connection}: {result}");
    }
}

#[test]
fn validate_refuses_the_retired_form_with_what_to_do() {
    let scratch = Scratch::new();
    let write = |name: &str, text: &str| {
        let path = scratch.0.join(name);
        std::fs::write(&path, text).unwrap();
        path
    };
    let cases = [
        write(
            "source.yaml",
            "api_version: runnel/v1\nkind: source\nid: pokeapi\nmanifest: manifest.yaml\n",
        ),
        write(
            "destination.yaml",
            "api_version: runnel/v1\nkind: destination\nid: out\ntype: gcs\nbucket: example\nformat: parquet\n",
        ),
        write(
            "connection.yaml",
            "api_version: runnel/v1\nkind: connection\nid: pokeapi-example\nsource: source.yaml\ndestination: destination.yaml\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\n",
        ),
    ];
    for path in cases {
        let output = validate(&path);
        assert_eq!(output.status.code(), Some(2), "{}", path.display());
        let diagnostics: Value = serde_json::from_slice(&output.stderr).expect("JSON diagnostics");
        let list = diagnostics.as_array().expect("a list");
        assert!(!list.is_empty());
        for diagnostic in list {
            assert_eq!(
                diagnostic["code"], "RNL-DOCUMENT-KIND-RETIRED",
                "{diagnostic}"
            );
            let message = diagnostic["message"].as_str().unwrap();
            assert!(message.contains("runnel connection create"), "{message}");
            assert!(message.contains("convert-three-documents.py"), "{message}");
        }
    }
}
