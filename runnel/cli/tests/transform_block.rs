//! The Pipeline document's `transform` stages through the `runnel` binary, offline. The core always
//! checks every stage. A Pipeline that extracts keeps its stages beside the extraction, which
//! `runnel` runs alone. A stage over a `runnel-view` source reads that source as it is, so the
//! pipeline extracts nothing, and the binary refuses it with `RNL-TRANSFORM-NOT-IN-RUNNEL`: Runnel
//! does not transform, and `runnel-transform run --stage` runs the stage. The refusal comes in
//! `validate`, `run` and `serve`, before any source or commit effect. The run path is in
//! `transform/cli/tests/transform_run.rs`.
#![cfg(all(feature = "gcs", feature = "http"))]

use serde_json::Value;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Writes a PokeAPI bundle, with `transform` (when given: the stages, indented under the key) in the
/// Pipeline document, and returns the Pipeline document's path. The bundle holds a copy of the
/// repository's PokeAPI manifest.
fn configuration(name: &str, stages: Option<&str>) -> PathBuf {
    let bundle = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transform-{name}"));
    let dir = bundle.join("pipelines");
    std::fs::create_dir_all(&dir).expect("create the test directory");
    std::fs::create_dir_all(bundle.join("manifests/pokeapi")).expect("create the manifest folder");
    std::fs::copy(
        repo_root().join("sources/pokeapi/0.1.0/manifest.yaml"),
        bundle.join("manifests/pokeapi/manifest.yaml"),
    )
    .expect("copy the manifest");
    let block = stages
        .map(|stages| format!("transform:\n{stages}"))
        .unwrap_or_default();
    let pipeline = dir.join("pipeline.yaml");
    std::fs::write(
        &pipeline,
        format!(
            "api_version: runnel/v1\nkind: pipeline\nid: pokeapi-transform\nsource:\n  manifest: pokeapi\n  config:\n    page_size: 200\ndestination:\n  manifest: gcs\n  config:\n    bucket: replace-with-your-bucket\n    format: parquet\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  write_mode: overwrite\n  schema:\n    type: object\n    properties:\n      id: {{type: integer}}\n      name: {{type: string}}\n    required: [id, name]\n{block}"
        ),
    )
    .expect("write the pipeline document");
    pipeline
}

fn validate(pipeline: &Path) -> (Option<i32>, Vec<Value>) {
    // The companion that checks each stage as a child is never consulted: an unset variable would
    // look for it beside the binary, and a path that names no file makes it a warning.
    let output: Output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["validate", "--json", "--pipeline"])
        .arg(pipeline)
        .env("RUNNEL_TRANSFORM_BIN", "/nonexistent/runnel-transform")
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

/// One stage over the `pokemon` stream, with the output tables given as `(name, primary key line)`
/// lines already indented by the caller. A stage id that is not the Pipeline's own: a Pipeline that
/// extracts keeps its id for the extraction.
fn stage(outputs: &str) -> String {
    format!("  pokemon-derived:\n    inputs: [{{stream: pokemon}}]\n    outputs:\n{outputs}")
}

/// One output table of a stage, with its SQL file and its schema; `key` is the `primary_key` line.
fn output(table: &str, key: Option<&str>) -> String {
    let key = key.map_or_else(String::new, |key| format!("        primary_key: {key}\n"));
    format!(
        "      {table}:\n        sql: transform/{table}.sql\n{key}        schema: {{type: object, properties: {{pokemon_id: {{type: integer}}, ability_name: {{type: string}}}}}}\n"
    )
}

#[test]
fn a_valid_stage_on_a_manifest_source_validates_in_every_build() {
    // The fixture's source is an API manifest: the Pipeline extracts, and the stage reads what it
    // committed. `runnel validate` checks the shape of the stage and leaves its SQL to the companion.
    let pipeline = configuration(
        "valid-stage",
        Some(&stage(&output(
            "pokemon_abilities",
            Some("[pokemon_id, ability_name]"),
        ))),
    );
    let (status, diagnostics) = validate(&pipeline);
    assert_eq!(status, Some(0), "{diagnostics:?}");
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
}

#[test]
fn two_outputs_that_each_name_a_key_pass_the_stage_rules() {
    let outputs = format!(
        "{}{}",
        output("pokemon_abilities", Some("[pokemon_id]")),
        output("pokemon_primary_type", Some("[pokemon_id]"))
    );
    let pipeline = configuration("two-outputs", Some(&stage(&outputs)));
    let (status, diagnostics) = validate(&pipeline);
    assert_eq!(status, Some(0), "{diagnostics:?}");
    assert!(diagnostics.is_empty(), "{diagnostics:?}");
}

#[test]
fn an_output_without_a_primary_key_is_refused_with_its_pointer() {
    let pipeline = configuration("no-key", Some(&stage(&output("pokemon_abilities", None))));
    let (status, diagnostics) = validate(&pipeline);
    assert_eq!(status, Some(2));
    assert_eq!(codes(&diagnostics), ["RNL-TRANSFORM-PRIMARY-KEY-REQUIRED"]);
    assert_eq!(
        diagnostics[0]["path"],
        "/transform/pokemon-derived/outputs/pokemon_abilities/primary_key"
    );
}

#[test]
fn an_invalid_output_name_names_its_pointer() {
    let pipeline = configuration(
        "bad-output-name",
        Some(&stage(&output("Pokemon-Abilities", Some("[pokemon_id]")))),
    );
    let (status, diagnostics) = validate(&pipeline);
    assert_eq!(status, Some(2));
    assert_eq!(codes(&diagnostics), ["RNL-TRANSFORM-OUTPUT-NAME-INVALID"]);
    assert_eq!(
        diagnostics[0]["path"],
        "/transform/pokemon-derived/outputs/Pokemon-Abilities"
    );
}

#[test]
fn a_stage_that_takes_the_pipeline_id_on_a_manifest_source_is_refused() {
    // The id of a stage names its state, so it is not the id of the Pipeline whose extraction has its own.
    let pipeline = configuration(
        "stage-takes-pipeline-id",
        Some(&format!(
            "  pokeapi-transform:\n    inputs: [{{stream: pokemon}}]\n    outputs:\n{}",
            output("pokemon_abilities", Some("[pokemon_id]"))
        )),
    );
    let (status, diagnostics) = validate(&pipeline);
    assert_eq!(status, Some(2));
    assert_eq!(codes(&diagnostics), ["RNL-STAGE-ID-TAKEN"]);
    assert_eq!(diagnostics[0]["path"], "/transform/pokeapi-transform");
}

#[test]
fn a_pipeline_without_stages_validates_in_every_build() {
    let pipeline = configuration("no-stage", None);
    let (status, diagnostics) = validate(&pipeline);
    assert_eq!(status, Some(0), "{diagnostics:?}");
    assert!(diagnostics.is_empty());
}

/// A derived project: a `runnel-view` source, which a stage reads as it is, so the core accepts the
/// stage and the binary's own refusal is what remains.
#[cfg(feature = "view")]
mod not_in_runnel {
    use super::codes;
    use serde_json::Value;
    use std::path::{Path, PathBuf};
    use std::process::{Command, Output};

    const NOT_IN_RUNNEL: &str = "RNL-TRANSFORM-NOT-IN-RUNNEL";

    const MESSAGE: &str = "Runnel does not transform. A pipeline with a transform stage on a view or files source is run by `runnel-transform run --stage`, and the origin pipeline it reads is run by `runnel run`.";

    /// A project whose pipeline holds a valid `transform` stage on a `runnel-view` source.
    fn project(name: &str) -> PathBuf {
        let bundle =
            Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("transform-not-in-runnel-{name}"));
        let dir = bundle.join("pipelines");
        std::fs::create_dir_all(&dir).expect("create the test directory");
        std::fs::create_dir_all(bundle.join("manifests/origin"))
            .expect("create the manifest folder");
        for (file, bytes) in [
            (
                "../manifests/origin/manifest.yaml",
                "api_version: runnel/v1\nkind: runnel-view\norigin:\n  pipeline_id: herbarium-memos\n  bucket: raw-bucket\n  format: parquet\nstreams:\n  - name: surveys\n",
            ),
            (
                "pipeline.yaml",
                "api_version: runnel/v1\nkind: pipeline\nid: derived-surveys\nsource:\n  manifest: origin\ndestination:\n  manifest: gcs\n  config:\n    bucket: derived-bucket\n    format: parquet\nstreams:\n  - name: surveys\n    sync_mode: incremental\ntransform:\n  derived-surveys:\n    inputs: [{stream: surveys}]\n    outputs:\n      survey_readings:\n        sql: transform/survey_readings.sql\n        primary_key: [leg_id]\n        schema:\n          type: object\n          properties:\n            leg_id: {type: string}\n          required: [leg_id]\n",
            ),
        ] {
            std::fs::write(dir.join(file), bytes).expect("write the fixture");
        }
        dir.join("pipeline.yaml")
    }

    fn assert_refused(output: &Output, what: &str) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{what}: {stderr}");
        assert!(stderr.contains(NOT_IN_RUNNEL), "{what}: {stderr}");
        assert!(stderr.contains(MESSAGE), "{what}: {stderr}");
    }

    #[test]
    fn validate_refuses_a_valid_stage() {
        let project = project("validate");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["validate", "--json", "--pipeline"])
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        assert_refused(&output, "validate");
        let diagnostics: Vec<Value> = serde_json::from_slice(&output.stderr).expect("diagnostics");
        assert_eq!(codes(&diagnostics), [NOT_IN_RUNNEL]);
        assert_eq!(diagnostics[0]["path"], "/transform");
        assert_eq!(diagnostics[0]["document"], "pipeline");
        assert_eq!(diagnostics[0]["message"], MESSAGE);
    }

    #[test]
    fn run_refuses_a_valid_stage_before_any_effect() {
        let project = project("run");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["run", "--json", "--pipeline"])
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        assert_refused(&output, "run");
    }

    /// A command that never runs the pipeline does not read the stage, so it neither refuses it
    /// nor reads its SQL files: `state reset` reaches its own confirmation check.
    #[test]
    fn a_command_that_never_runs_the_pipeline_does_not_refuse_the_stage() {
        let project = project("state");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["state", "reset", "--stream-key", "surveys", "--pipeline"])
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{stderr}");
        assert!(
            stderr.contains("RNL-STATE-RESET-CONFIRMATION-REQUIRED"),
            "{stderr}"
        );
        assert!(!stderr.contains(NOT_IN_RUNNEL), "{stderr}");
    }

    #[test]
    fn serve_refuses_a_valid_stage_before_it_listens() {
        let project = project("serve");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["serve", "--port", "0", "--pipeline"])
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        assert_refused(&output, "serve");
    }
}

/// A pipeline with an `enrich` stage, on a `runnel-view` source so the core accepts the stage: the
/// binary's own refusal, `RNL-ENRICH-NOT-IN-RUNNEL`, is what remains.
#[cfg(feature = "view")]
mod enrich_not_in_runnel {
    use super::codes;
    use serde_json::Value;
    use std::path::{Path, PathBuf};
    use std::process::{Command, Output};

    const NOT_IN_RUNNEL: &str = "RNL-ENRICH-NOT-IN-RUNNEL";

    const MESSAGE: &str = "Runnel does not enrich. A pipeline with an enrich stage on a view or files source is run by `runnel-enrich run --stage`, and the origin pipeline it reads is run by `runnel run`.";

    fn project(name: &str) -> PathBuf {
        let bundle =
            Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("enrich-not-in-runnel-{name}"));
        let dir = bundle.join("pipelines");
        std::fs::create_dir_all(&dir).expect("create the test directory");
        std::fs::create_dir_all(bundle.join("manifests/origin"))
            .expect("create the manifest folder");
        for (file, bytes) in [
            (
                "../manifests/origin/manifest.yaml",
                "api_version: runnel/v1\nkind: runnel-view\norigin:\n  pipeline_id: herbarium-survey_memos\n  bucket: raw-bucket\n  format: parquet\nstreams:\n  - name: survey_memos\n",
            ),
            (
                "pipeline.yaml",
                "api_version: runnel/v1\nkind: pipeline\nid: surveys-enriched\nsource:\n  manifest: origin\ndestination:\n  manifest: gcs\n  config:\n    bucket: derived-bucket\n    format: parquet\nstreams:\n  - name: survey_memos\n    sync_mode: incremental\nenrich:\n  surveys-enriched:\n    input: {stream: survey_memos}\n    model: {provider: vertex, project: p, location: us-central1, name: gemini-2.5-flash}\n    outputs:\n      memo_enrichment:\n        primary_key: [survey_id]\n        operations:\n          transcript: {kind: transcription}\n        schema:\n          type: object\n          properties:\n            survey_id: {type: string}\n          required: [survey_id]\n",
            ),
        ] {
            std::fs::write(dir.join(file), bytes).expect("write the fixture");
        }
        dir.join("pipeline.yaml")
    }

    fn assert_refused(output: &Output, what: &str) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(2), "{what}: {stderr}");
        assert!(stderr.contains(NOT_IN_RUNNEL), "{what}: {stderr}");
        assert!(stderr.contains(MESSAGE), "{what}: {stderr}");
    }

    #[test]
    fn validate_refuses_an_enrich_stage() {
        let project = project("validate");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["validate", "--json", "--pipeline"])
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        assert_refused(&output, "validate");
        let diagnostics: Vec<Value> = serde_json::from_slice(&output.stderr).expect("diagnostics");
        assert_eq!(codes(&diagnostics), [NOT_IN_RUNNEL]);
        assert_eq!(diagnostics[0]["path"], "/enrich");
        assert_eq!(diagnostics[0]["document"], "pipeline");
        assert_eq!(diagnostics[0]["message"], MESSAGE);
    }

    #[test]
    fn run_and_serve_refuse_an_enrich_stage_before_any_effect() {
        let project = project("run");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["run", "--json", "--pipeline"])
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        assert_refused(&output, "run");
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["serve", "--port", "0", "--pipeline"])
            .arg(&project)
            .output()
            .expect("run the Runnel CLI");
        assert_refused(&output, "serve");
    }
}

/// With `--json`, standard output is the one JSON document of the report: the line for a stage that
/// its companion accepted goes to standard error. The companion here is a script that answers its
/// identity and accepts every `validate`.
#[cfg(unix)]
#[test]
fn a_stage_that_its_companion_accepts_leaves_standard_output_one_json_document() {
    use std::os::unix::fs::PermissionsExt;

    let pipeline = configuration(
        "stage-json",
        Some(&stage(&output(
            "pokemon_abilities",
            Some("[pokemon_id, ability_name]"),
        ))),
    );
    let companion = pipeline.with_file_name("companion-that-accepts.sh");
    std::fs::write(
        &companion,
        format!(
            "#!/bin/sh\ncase \"$1\" in\n  --version) printf '{{\"product\":\"{}\",\"version\":\"{}\"}}\\n' ;;\n  validate) exit 0 ;;\n  *) exit 64 ;;\nesac\n",
            runnel_core::product::binary::TRANSFORM,
            env!("CARGO_PKG_VERSION")
        ),
    )
    .expect("write the companion");
    std::fs::set_permissions(&companion, std::fs::Permissions::from_mode(0o755))
        .expect("make the companion executable");

    let output: Output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["validate", "--json", "--pipeline"])
        .arg(&pipeline)
        .env(runnel_core::product::env::TRANSFORM_BIN, &companion)
        .output()
        .expect("run the Runnel CLI");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(0), "{stderr}");
    let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
        panic!(
            "standard output is not one JSON document ({error}): {}",
            String::from_utf8_lossy(&output.stdout)
        )
    });
    assert!(report["selected_streams"].is_u64(), "{report}");
    assert!(
        stderr.contains("Stage pokemon-derived (transform): valid."),
        "{stderr}"
    );
}
