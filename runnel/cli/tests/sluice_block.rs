//! The Connection document's `sluice` block through the `runnel` binary, offline. The core
//! always checks the block and the source gate. The binary then refuses any block that passed those
//! checks with `RNL-SLUICE-NOT-IN-RUNNEL`: Runnel does not transform, and `sluice run` runs the
//! connection that carries the block. The refusal comes in `validate`, `run` and `serve`, before any
//! source or commit effect. The run path is in `sluice/cli/tests/transform_run.rs`.
#![cfg(all(feature = "gcs", feature = "http"))]

use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Writes a PokeAPI bundle, with `sluice` (when given) in the Connection document, and returns the
/// Connection document's path. The bundle holds a copy of the repository's PokeAPI manifest.
fn configuration(name: &str, block: Option<&str>) -> PathBuf {
    let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transform-{name}"));
    let dir = bundle.join("connections");
    std::fs::create_dir_all(&dir).expect("create the test directory");
    std::fs::create_dir_all(bundle.join("manifests/pokeapi")).expect("create the manifest folder");
    std::fs::copy(
        repo_root().join("sources/pokeapi/manifest.yaml"),
        bundle.join("manifests/pokeapi/manifest.yaml"),
    )
    .expect("copy the manifest");
    let block = block
        .map(|block| format!("sluice:\n{block}"))
        .unwrap_or_default();
    let connection = dir.join("connection.yaml");
    std::fs::write(
        &connection,
        format!(
            "api_version: runnel/v1\nkind: connection\nid: pokeapi-transform\nsource:\n  manifest: pokeapi\n  config:\n    page_size: 200\ndestination:\n  manifest: gcs\n  config:\n    bucket: replace-with-your-bucket\n    format: parquet\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n  schema:\n    type: object\n    properties:\n      id: {{type: integer}}\n      name: {{type: string}}\n    required: [id, name]\n{block}"
        ),
    )
    .expect("write the connection document");
    connection
}

fn validate(connection: &Path) -> (Option<i32>, Vec<Value>) {
    let output: Output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["validate", "--json", "--connection"])
        .arg(connection)
        .output()
        .expect("run the Runnel CLI");
    // A refused configuration prints its diagnostics as a JSON array on standard error.
    let diagnostics = match serde_json::from_slice::<Value>(&output.stderr) {
        Ok(Value::Array(found)) => found,
        _ => Vec::new(),
    };
    (output.status.code(), diagnostics)
}

fn codes(diagnostics: &[Value]) -> Vec<&str> {
    diagnostics
        .iter()
        .map(|d| d["code"].as_str().expect("code"))
        .collect()
}

const VALID_BLOCK: &str = "  outputs:\n    pokemon_abilities:\n      sql: transform/pokemon_abilities.sql\n      primary_key: [pokemon_id, ability_name]\n";

#[test]
fn a_valid_block_on_a_manifest_source_is_refused_by_the_source_gate_in_every_build() {
    // The fixture's source is an Airbyte manifest; only a runnel-view source may carry a block.
    let connection = configuration("valid-block", Some(VALID_BLOCK));
    let (status, diagnostics) = validate(&connection);
    assert_eq!(status, Some(2));
    assert_eq!(codes(&diagnostics), ["RNL-SLUICE-SOURCE-UNSUPPORTED"]);
}

#[test]
fn two_outputs_that_each_name_a_key_pass_the_block_rules_and_reach_the_source_gate() {
    let connection = configuration(
        "two-outputs",
        Some(
            "  outputs:\n    pokemon_abilities:\n      sql: transform/pokemon_abilities.sql\n      primary_key: [pokemon_id]\n    pokemon_primary_type:\n      sql: transform/pokemon_primary_type.sql\n      primary_key: [pokemon_id]\n",
        ),
    );
    let (status, diagnostics) = validate(&connection);
    assert_eq!(status, Some(2));
    assert_eq!(codes(&diagnostics), ["RNL-SLUICE-SOURCE-UNSUPPORTED"]);
}

#[test]
fn an_output_without_a_primary_key_is_refused_with_its_pointer() {
    let connection = configuration(
        "no-key",
        Some("  outputs:\n    pokemon_abilities:\n      sql: transform/pokemon_abilities.sql\n"),
    );
    let (status, diagnostics) = validate(&connection);
    assert_eq!(status, Some(2));
    assert_eq!(codes(&diagnostics), ["RNL-SLUICE-PRIMARY-KEY-REQUIRED"]);
    assert_eq!(
        diagnostics[0]["path"],
        "/sluice/outputs/pokemon_abilities/primary_key"
    );
}

#[test]
fn an_invalid_transform_block_names_its_pointer() {
    let connection = configuration(
        "bad-output-name",
        Some(
            "  outputs:\n    Pokemon-Abilities:\n      sql: transform/abilities.sql\n      primary_key: [pokemon_id]\n",
        ),
    );
    let (status, diagnostics) = validate(&connection);
    assert_eq!(status, Some(2));
    assert_eq!(codes(&diagnostics), ["RNL-SLUICE-OUTPUT-NAME-INVALID"]);
    assert_eq!(diagnostics[0]["path"], "/sluice/outputs/Pokemon-Abilities");
}

/// The block is named `sluice`: the capability's old name is an ordinary unknown field.
#[test]
fn the_old_spelling_of_the_block_key_is_an_unknown_field() {
    let connection = configuration("old-key", None);
    let mut text = std::fs::read_to_string(&connection).expect("read the connection document");
    text.push_str(&format!("transform:\n{VALID_BLOCK}"));
    std::fs::write(&connection, text).expect("write the connection document");
    let (status, diagnostics) = validate(&connection);
    assert_eq!(status, Some(2));
    assert_eq!(codes(&diagnostics), ["RNL-DOCUMENT-UNKNOWN-FIELD"]);
    assert_eq!(diagnostics[0]["path"], "/transform");
}

#[test]
fn a_connection_without_the_block_validates_in_every_build() {
    let connection = configuration("no-block", None);
    let (status, diagnostics) = validate(&connection);
    assert_eq!(status, Some(0), "{diagnostics:?}");
    assert!(diagnostics.is_empty());
}

/// A derived project: a `runnel-view` source, which may carry a block, so the core accepts the block
/// and the binary's own refusal is what remains.
#[cfg(feature = "view")]
mod not_in_runnel {
    use super::codes;
    use serde_json::Value;
    use std::path::{Path, PathBuf};
    use std::process::{Command, Output};

    const NOT_IN_RUNNEL: &str = "RNL-SLUICE-NOT-IN-RUNNEL";

    const MESSAGE: &str = "Runnel does not transform. A connection with a sluice block is run by `sluice run`, and the origin connection it reads is run by `runnel run`.";

    /// A project whose connection holds a valid `sluice` block on a `runnel-view` source.
    fn project(name: &str) -> PathBuf {
        let bundle =
            Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transform-not-in-runnel-{name}"));
        let dir = bundle.join("connections");
        std::fs::create_dir_all(&dir).expect("create the test directory");
        std::fs::create_dir_all(bundle.join("manifests/origin"))
            .expect("create the manifest folder");
        for (file, bytes) in [
            (
                "../manifests/origin/manifest.yaml",
                "api_version: runnel/v1\nkind: runnel-view\norigin:\n  connection_id: herbarium-memos\n  bucket: raw-bucket\n  format: parquet\nstreams:\n  - name: surveys\n",
            ),
            (
                "connection.yaml",
                "api_version: runnel/v1\nkind: connection\nid: derived-surveys\nsource:\n  manifest: origin\ndestination:\n  manifest: gcs\n  config:\n    bucket: derived-bucket\n    format: parquet\nstreams:\n  - name: surveys\n    sync_mode: incremental\nsluice:\n  outputs:\n    survey_readings:\n      sql: transform/survey_readings.sql\n      primary_key: [leg_id]\noutput:\n  write_mode: append_deduped\n  schema:\n    type: object\n    properties:\n      value: {type: integer}\n  stream_schemas:\n    survey_readings:\n      type: object\n      properties:\n        leg_id: {type: string}\n      required: [leg_id]\n",
            ),
        ] {
            std::fs::write(dir.join(file), bytes).expect("write the fixture");
        }
        dir.join("connection.yaml")
    }

    fn assert_refused(output: &Output, what: &str) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{what}: {stderr}");
        assert!(stderr.contains(NOT_IN_RUNNEL), "{what}: {stderr}");
        assert!(stderr.contains(MESSAGE), "{what}: {stderr}");
    }

    #[test]
    fn validate_refuses_a_valid_block_with_the_new_code() {
        let project = project("validate");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["validate", "--json", "--connection"])
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        assert_refused(&output, "validate");
        let diagnostics: Vec<Value> = serde_json::from_slice(&output.stderr).expect("diagnostics");
        assert_eq!(codes(&diagnostics), [NOT_IN_RUNNEL]);
        assert_eq!(diagnostics[0]["path"], "/sluice");
        assert_eq!(diagnostics[0]["document"], "connection");
        assert_eq!(diagnostics[0]["message"], MESSAGE);
    }

    #[test]
    fn run_refuses_a_valid_block_before_any_effect() {
        let project = project("run");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["run", "--json", "--connection"])
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        assert_refused(&output, "run");
    }

    /// A command that never runs the connection does not read the block, so it neither refuses it
    /// nor reads its SQL files: `state import` reaches its own input check.
    #[test]
    fn a_command_that_never_runs_the_connection_does_not_refuse_the_block() {
        let project = project("state");
        let missing = project.with_file_name("no-such-state.json");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args([
                "state",
                "import",
                "--from",
                "airbyte",
                "--dry-run",
                "--state-file",
            ])
            .arg(&missing)
            .arg("--connection")
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{stderr}");
        assert!(
            stderr.contains("RNL-STATE-IMPORT-INPUT-INVALID"),
            "{stderr}"
        );
        assert!(!stderr.contains(NOT_IN_RUNNEL), "{stderr}");
        assert!(
            !stderr.contains("RNL-STATE-IMPORT-CONFIGURATION-INVALID"),
            "{stderr}"
        );
    }

    #[test]
    fn serve_refuses_a_valid_block_before_it_listens() {
        let project = project("serve");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["serve", "--port", "0", "--connection"])
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        assert_refused(&output, "serve");
    }
}

/// A connection with an `ouzel` block, on a `runnel-view` source so the core accepts the block: the
/// binary's own refusal, `RNL-OUZEL-NOT-IN-RUNNEL`, is what remains.
#[cfg(feature = "view")]
mod enrich_not_in_runnel {
    use super::codes;
    use serde_json::Value;
    use std::path::{Path, PathBuf};
    use std::process::{Command, Output};

    const NOT_IN_RUNNEL: &str = "RNL-OUZEL-NOT-IN-RUNNEL";

    const MESSAGE: &str = "Runnel does not enrich. A connection with an ouzel block is run by `ouzel run`, and the origin connection it reads is run by `runnel run`.";

    fn project(name: &str) -> PathBuf {
        let bundle =
            Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("enrich-not-in-runnel-{name}"));
        let dir = bundle.join("connections");
        std::fs::create_dir_all(&dir).expect("create the test directory");
        std::fs::create_dir_all(bundle.join("manifests/origin"))
            .expect("create the manifest folder");
        for (file, bytes) in [
            (
                "../manifests/origin/manifest.yaml",
                "api_version: runnel/v1\nkind: runnel-view\norigin:\n  connection_id: herbarium-survey_memos\n  bucket: raw-bucket\n  format: parquet\nstreams:\n  - name: survey_memos\n",
            ),
            (
                "connection.yaml",
                "api_version: runnel/v1\nkind: connection\nid: surveys-enriched\nsource:\n  manifest: origin\ndestination:\n  manifest: gcs\n  config:\n    bucket: derived-bucket\n    format: parquet\nstreams:\n  - name: survey_memos\n    sync_mode: incremental\nouzel:\n  stream: survey_memos\n  model: {provider: vertex, project: p, location: us-central1, name: gemini-2.5-flash}\n  outputs:\n    memo_enrichment:\n      primary_key: [survey_id]\n      operations:\n        transcript: {kind: transcription}\noutput:\n  write_mode: append_deduped\n  schema:\n    type: object\n    properties:\n      value: {type: integer}\n  stream_schemas:\n    memo_enrichment:\n      type: object\n      properties:\n        survey_id: {type: string}\n      required: [survey_id]\n",
            ),
        ] {
            std::fs::write(dir.join(file), bytes).expect("write the fixture");
        }
        dir.join("connection.yaml")
    }

    fn assert_refused(output: &Output, what: &str) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{what}: {stderr}");
        assert!(stderr.contains(NOT_IN_RUNNEL), "{what}: {stderr}");
        assert!(stderr.contains(MESSAGE), "{what}: {stderr}");
    }

    #[test]
    fn validate_refuses_an_enrich_block() {
        let project = project("validate");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["validate", "--json", "--connection"])
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        assert_refused(&output, "validate");
        let diagnostics: Vec<Value> = serde_json::from_slice(&output.stderr).expect("diagnostics");
        assert_eq!(codes(&diagnostics), [NOT_IN_RUNNEL]);
        assert_eq!(diagnostics[0]["path"], "/ouzel");
        assert_eq!(diagnostics[0]["document"], "connection");
        assert_eq!(diagnostics[0]["message"], MESSAGE);
    }

    #[test]
    fn run_and_serve_refuse_an_enrich_block_before_any_effect() {
        let project = project("run");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["run", "--json", "--connection"])
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        assert_refused(&output, "run");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["serve", "--port", "0", "--connection"])
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        assert_refused(&output, "serve");
    }
}
