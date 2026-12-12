//! Operator commands (`status`, `state reset`, `state import`) and `serve` now consult the
//! destination contract (`open_control` / `supports_control_store`), so `s3` and `azure_blob`
//! are accepted instead of refused with `RNL-DESTINATION-OPERATION-UNSUPPORTED`.
#![cfg(all(feature = "gcs", feature = "s3", feature = "azure"))]

use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, Output};

const CODE: &str = "RNL-DESTINATION-OPERATION-UNSUPPORTED";
const DESTINATION_TYPES: [&str; 2] = ["s3", "azure_blob"];
const AZURE_KEY_ENV: &str = "RUNNEL_REFUSAL_TEST_AZURE_KEY";
const AZURE_KEY_VALUE: &str = "cnVubmVsLWVtdWxhdG9yLXRlc3Qta2V5LTAwMDA=";

struct Project {
    root: PathBuf,
    connection: PathBuf,
}

impl Project {
    fn new(destination_type: &str) -> Self {
        let endpoint = {
            let listener = TcpListener::bind("127.0.0.1:0").expect("bind a loopback listener");
            format!("http://{}", listener.local_addr().unwrap())
        };
        let root = std::env::temp_dir().join(format!("runnel-accepted-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(&root).unwrap();
        let store = match destination_type {
            "s3" => format!(
                "  config:\n    bucket: fixture-bucket\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet\n"
            ),
            _ => format!(
                "  config:\n    account: fixtureaccount\n    container: fixture-container\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{AZURE_KEY_ENV}\n"
            ),
        };
        let manifest_dir = root.join("manifests/pokeapi");
        fs::create_dir_all(&manifest_dir).unwrap();
        fs::write(
            manifest_dir.join("manifest.yaml"),
            include_str!("../../../sources/pokeapi/manifest.yaml"),
        )
        .unwrap();
        fs::create_dir(root.join("connections")).unwrap();
        let connection = root.join("connections/connection.yaml");
        fs::write(
            &connection,
            format!(
                "api_version: runnel/v1\nkind: connection\nid: pokeapi-accepted\nsource:\n  manifest: pokeapi\ndestination:\n  manifest: {destination_type}\n{store}streams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  prefix: pokeapi/\n  write_mode: overwrite\n"
            ),
        )
        .unwrap();
        fs::write(root.join("state.json"), "[]\n").unwrap();
        Self { root, connection }
    }

    fn runnel(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(args)
            .env("AWS_ACCESS_KEY_ID", "test")
            .env("AWS_SECRET_ACCESS_KEY", "test")
            .env(AZURE_KEY_ENV, AZURE_KEY_VALUE)
            .output()
            .expect("run the Runnel CLI")
    }
}

impl Drop for Project {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn combined(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn status_accepts_s3_and_azure_blob_and_reaches_the_contract() {
    for destination_type in DESTINATION_TYPES {
        let project = Project::new(destination_type);
        let connection = project.connection.to_str().unwrap();
        let output = project.runnel(&[
            "status",
            "--run-id",
            "11111111-1111-4111-8111-111111111111",
            "--connection",
            connection,
            "--json",
        ]);
        let text = combined(&output);
        assert!(
            !text.contains(CODE),
            "{destination_type} must not be refused as unsupported: {text}"
        );
    }
}

#[test]
fn state_reset_accepts_s3_and_azure_blob_and_reaches_the_contract() {
    for destination_type in DESTINATION_TYPES {
        let project = Project::new(destination_type);
        let connection = project.connection.to_str().unwrap();
        let output = project.runnel(&[
            "state",
            "reset",
            "--connection",
            connection,
            "--stream-key",
            "pokemon",
            "--confirm",
            "pokemon",
        ]);
        let text = combined(&output);
        assert!(
            !text.contains(CODE),
            "{destination_type} must not be refused as unsupported: {text}"
        );
    }
}

#[test]
fn state_import_accepts_s3_and_azure_blob_without_type_refusal() {
    for destination_type in DESTINATION_TYPES {
        let project = Project::new(destination_type);
        let connection = project.connection.to_str().unwrap();
        let state = project.root.join("state.json");
        let state = state.to_str().unwrap();
        let output = project.runnel(&[
            "state",
            "import",
            "--from",
            "airbyte",
            "--state-file",
            state,
            "--connection",
            connection,
        ]);
        let text = combined(&output);
        assert!(
            !text.contains(CODE),
            "{destination_type} must not be refused as unsupported: {text}"
        );
        // Empty Airbyte state fails state validation, not destination type refusal.
        assert!(
            text.contains("RNL-STATE-IMPORT-EQUIVALENCE-FAILED"),
            "{text}"
        );
    }
}
