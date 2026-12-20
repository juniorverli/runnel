//! T41 (runnel-transform half): `runnel-transform describe` over a bundle of one stage, golden text and `--json`.
//!
//! The bundle is a transform of the `pokemon` pipeline: a Pipeline whose source block names a
//! view manifest, beside the SQL file of its one output.
//! Set `UPDATE_GOLDEN=1` to rewrite the golden files after an intended change.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};

const PIPELINE: &str = r#"api_version: runnel/v1
kind: pipeline
id: pokemon-transform
source:
  manifest: pokemon-view
destination:
  manifest: gcs
  config:
    bucket: example-bucket
    format: parquet
streams:
  - name: pokemon
    sync_mode: incremental
transform:
  pokemon-transform:
    inputs: [{stream: pokemon}]
    outputs:
      pokemon:
        sql: sql/pokemon.sql
        primary_key: [name, url]
        schema:
          type: object
          properties:
            name: {type: string}
            url: {type: string, format: uri}
          required: [name, url]
"#;

const VIEW: &str = r#"api_version: runnel/v1
kind: runnel-view
origin: {bucket: example-bucket, pipeline_id: pokemon, format: parquet}
streams: [{name: pokemon}]
"#;

const SQL: &str = "SELECT\n  \"name\",\n  \"url\"\nFROM pokemon\n";

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// A new bundle of the stage, and the directory of its Pipeline.
fn example() -> PathBuf {
    let bundle = std::env::temp_dir().join(format!(
        "transform-describe-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&bundle);
    let pipeline = bundle.join("pipelines/pokemon-transform");
    for (path, text) in [
        (pipeline.join("pipeline.yaml"), PIPELINE),
        (pipeline.join("sql/pokemon.sql"), SQL),
        (bundle.join("manifests/pokemon-view/manifest.yaml"), VIEW),
    ] {
        std::fs::create_dir_all(path.parent().expect("a file has a directory")).unwrap();
        std::fs::write(path, text).unwrap();
    }
    pipeline
}

fn describe(args: &[&str]) -> (Option<i32>, String, String) {
    let output = Command::new(env!("CARGO_BIN_EXE_runnel-transform"))
        .arg("describe")
        .args(args)
        .arg("--pipeline")
        .arg("pipeline.yaml")
        .env_remove("RUNNEL_TRANSFORM_LOG_LEVEL")
        .current_dir(example())
        .output()
        .expect("run runnel-transform describe");
    (
        output.status.code(),
        String::from_utf8(output.stdout).expect("UTF-8"),
        String::from_utf8(output.stderr).expect("UTF-8"),
    )
}

fn golden(name: &str, actual: &str) {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/golden")
        .join(name);
    if std::env::var_os("UPDATE_GOLDEN").is_some() {
        std::fs::write(&path, actual).expect("write the golden file");
    }
    let expected = std::fs::read_to_string(&path).expect("read the golden file");
    assert_eq!(
        actual, expected,
        "{name} differs: UPDATE_GOLDEN=1 rewrites it"
    );
}

#[test]
fn describe_text_matches_the_golden_file() {
    let (code, stdout, stderr) = describe(&[]);
    assert_eq!((code, stderr.as_str()), (Some(0), ""));
    golden("describe_pokemon.txt", &stdout);
}

#[test]
fn describe_json_matches_the_golden_file() {
    let (code, stdout, stderr) = describe(&["--json"]);
    assert_eq!((code, stderr.as_str()), (Some(0), ""));
    let value: serde_json::Value = serde_json::from_str(&stdout).expect("JSON");
    assert_eq!(value["schema_version"], 1);
    golden("describe_pokemon.json", &stdout);
}

#[test]
fn a_stage_that_is_not_in_the_pipeline_is_refused() {
    let (code, stdout, stderr) = describe(&["--stage", "nope"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert_eq!(stdout, "");
    assert_eq!(
        stderr,
        "RNL-STAGE-NOT-FOUND [pipeline] --stage names a stage the pipeline does not hold. at /transform\n  stage `nope`; the pipeline's stage is `pokemon-transform`\n  Action: Name a stage the pipeline holds, or leave --stage out when it holds one; describe prints the stage ids.\nRun `runnel explain RNL-STAGE-NOT-FOUND` for what this code means.\n"
    );
}

#[test]
fn a_stage_that_is_not_in_the_pipeline_is_refused_as_json() {
    let (code, stdout, stderr) = describe(&["--stage", "nope", "--json"]);
    assert_eq!(code, Some(2), "{stderr}");
    assert_eq!(stdout, "");
    let value: serde_json::Value = serde_json::from_str(&stderr).expect("JSON");
    assert_eq!(value[0]["code"], "RNL-STAGE-NOT-FOUND");
    assert_eq!(value[0]["path"], "/transform");
}

#[test]
fn the_one_stage_is_named_by_its_id() {
    let (code, stdout, _) = describe(&["--stage", "pokemon-transform"]);
    assert_eq!(code, Some(0));
    assert!(stdout.starts_with("Stage pokemon-transform\n"), "{stdout}");
}
