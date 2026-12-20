//! `runnel-ops flat-parts` input refusals, before any storage access. A pipeline that does not
//! load is refused with the loader's diagnostics, so the operator sees why instead of a bare
//! `RNL-CONFIGURATION-INVALID`.
#![cfg(feature = "gcs")]

use std::{fs, path::PathBuf, process::Command};

struct FixtureDir(PathBuf);

impl FixtureDir {
    /// An empty bundle: the directory `pipelines` of the Pipeline, beside `manifests`.
    fn bundle() -> Self {
        let dir =
            Self(std::env::temp_dir().join(format!("runnel-flat-parts-{}", uuid::Uuid::new_v4())));
        fs::create_dir_all(dir.0.join("pipelines")).unwrap();
        dir
    }

    fn pipeline(&self) -> PathBuf {
        self.0.join("pipelines/pipeline.yaml")
    }

    /// A Pipeline whose source block names a manifest the bundle does not hold.
    fn new() -> Self {
        let dir = Self::bundle();
        fs::write(
            dir.pipeline(),
            "api_version: runnel/v1\nkind: pipeline\nid: pokeapi-example\nsource:\n  manifest: pokeapi\n  config:\n    page_size: 200\ndestination:\n  manifest: gcs\n  config:\n    bucket: fixture-bucket\n    format: parquet\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  prefix: pokeapi/\n  write_mode: overwrite\n",
        )
        .unwrap();
        dir
    }

    /// A Pipeline whose GCS destination writes `format` with `layout: flat_parts`. Its source is the
    /// PokeAPI manifest in this repository, so the Pipeline loads.
    fn flat_parts(format: &str) -> Self {
        let dir = Self::bundle();
        let manifest = dir.0.join("manifests/pokeapi/manifest.yaml");
        fs::create_dir_all(manifest.parent().unwrap()).unwrap();
        fs::write(
            manifest,
            include_str!("../../../sources/pokeapi/0.1.0/manifest.yaml"),
        )
        .unwrap();
        fs::write(
            dir.pipeline(),
            format!("api_version: runnel/v1\nkind: pipeline\nid: pokeapi-{format}\nsource:\n  manifest: pokeapi\n  config:\n    page_size: 200\ndestination:\n  manifest: gcs\n  config:\n    bucket: fixture-bucket\n    format: {format}\n    layout: flat_parts\nstreams:\n  - name: pokemon\n    sync_mode: full_refresh\noutput:\n  prefix: pokeapi/\n  write_mode: overwrite\n"),
        )
        .unwrap();
        dir
    }
}

impl Drop for FixtureDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// The fixture holds the Pipeline document alone, so the manifest its source block names is not
/// found.
#[test]
fn a_pipeline_that_does_not_load_is_refused_with_its_diagnostics() {
    let dir = FixtureDir::new();
    let output = Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
        .args(["flat-parts", "--pipeline"])
        .arg(dir.pipeline())
        .arg("--json")
        .output()
        .expect("run runnel-ops flat-parts");
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stderr.is_empty());
    let refusal: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("a JSON refusal");
    assert_eq!(refusal["code"], "RNL-CONFIGURATION-INVALID");
    let diagnostics = refusal["diagnostics"].as_array().expect("diagnostics");
    assert!(!diagnostics.is_empty());
    assert!(diagnostics.iter().all(|diagnostic| {
        diagnostic["code"]
            .as_str()
            .is_some_and(|code| code.starts_with("RNL-"))
            && diagnostic["document"].is_string()
            && diagnostic["path"].is_string()
            && diagnostic["message"].is_string()
    }));
}

/// A destination that declares flat_parts loads, so the refusal comes from the compaction check,
/// which runs before any storage is reached. The refusal names the format and the feature.
fn assert_compaction_refused(format: &str) {
    let dir = FixtureDir::flat_parts(format);
    let output = Command::new(env!("CARGO_BIN_EXE_runnel-ops"))
        .args(["flat-parts", "--pipeline"])
        .arg(dir.pipeline())
        .args(["--compact", "--json"])
        .output()
        .expect("run runnel-ops flat-parts");
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stderr.is_empty());
    let refusal: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("a JSON refusal");
    assert_eq!(refusal["code"], "RNL-CONFIGURATION-INVALID");
    let diagnostics = refusal["diagnostics"].as_array().expect("diagnostics");
    assert_eq!(diagnostics.len(), 1);
    assert_eq!(
        diagnostics[0]["code"],
        "RNL-DESTINATION-FORMAT-FEATURE-UNSUPPORTED"
    );
    assert_eq!(diagnostics[0]["path"], "/format");
    let message = diagnostics[0]["message"].as_str().expect("a message");
    assert!(
        message.contains(&format!("{format} destination cannot be compacted")),
        "{message}"
    );
}

#[test]
fn a_csv_destination_is_refused_compaction_before_any_storage_access() {
    assert_compaction_refused("csv");
}

#[test]
fn an_orc_destination_is_refused_compaction_before_any_storage_access() {
    assert_compaction_refused("orc");
}

#[test]
fn a_jsonl_destination_is_refused_compaction_before_any_storage_access() {
    assert_compaction_refused("jsonl");
}
