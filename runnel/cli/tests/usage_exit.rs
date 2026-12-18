//! Process-level coverage of the shared command-line exit contract.
use std::fs;
use std::path::PathBuf;
use std::process::Command;

const PIPELINE_PATH: &str = "pipelines/pokeapi/pipeline.yaml";
const MANIFEST_PATH: &str = "manifests/pokeapi/manifest.yaml";
const WORKFLOW_PATH: &str = ".github/workflows/validate-pipelines.yml";

struct PipelinesRepository(PathBuf);

impl PipelinesRepository {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("runnel-usage-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let repository = Self(root);
        repository.write(
            PIPELINE_PATH,
            r#"api_version: runnel/v1
kind: pipeline
id: pokeapi
source:
  manifest: pokeapi
  config:
    page_size: 200
destination:
  manifest: local
  config:
    path: data
    format: parquet
output:
  prefix: pokeapi/
  schema:
    type: object
    properties:
      name: {type: string}
      url: {type: string, format: uri}
    required: [name, url]
  write_mode: overwrite
streams:
  - name: pokemon
    sync_mode: full_refresh
"#,
        );
        repository.write(
            MANIFEST_PATH,
            include_str!("../../../sources/pokeapi/0.1.0/manifest.yaml"),
        );
        repository
    }

    fn write(&self, path: &str, contents: &str) {
        let path = self.0.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, contents).unwrap();
    }
}

impl Drop for PipelinesRepository {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn help_succeeds_and_invalid_arguments_are_usage_errors() {
    for (args, expected) in [(&["--help"][..], 0), (&["--definitely-invalid"][..], 64)] {
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(args)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(expected), "{args:?}");
        if expected == 0 {
            assert!(!output.stdout.is_empty());
        } else {
            assert!(!output.stderr.is_empty());
        }
    }
}

#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn inspect_command_outputs_json_for_pipeline_file() {
    let repository = PipelinesRepository::new();
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["--json", "inspect", "--file"])
        .arg(repository.0.join(PIPELINE_PATH))
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    let summary: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(
        summary,
        serde_json::json!({"config": {"page_size": 200}, "kind": "pipeline", "selected_streams": 1})
    );
}

// The template names a declarative source and a `local` destination, so the build must compile both.
#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn validate_accepts_pipelines_repository_template() {
    let repository = PipelinesRepository::new();
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["--json", "validate", "--pipeline"])
        .arg(repository.0.join(PIPELINE_PATH))
        .current_dir(&repository.0)
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "validation failed with {}\nstdout: {}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["source_type"], "api");
    assert_eq!(report["selected_streams"].as_u64(), Some(1));
    assert!(report.get("warnings").is_none(), "{report}");
}

#[test]
fn pipelines_repository_template_uses_one_pipeline_document_and_valid_workflow_yaml() {
    let repository = PipelinesRepository::new();
    repository.write(
        WORKFLOW_PATH,
        r#"name: Validate pipelines
on:
  pull_request:
jobs:
  validate:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: runnel validate --pipeline pipelines/pokeapi/pipeline.yaml
"#,
    );
    let read_yaml = |path: &str| -> serde_json::Value {
        let text = fs::read_to_string(repository.0.join(path)).unwrap();
        serde_saphyr::from_str(&text).unwrap_or_else(|error| panic!("{path}: {error}"))
    };

    let pipeline = read_yaml(PIPELINE_PATH);
    assert_eq!(pipeline["kind"], "pipeline");
    assert_eq!(pipeline["source"]["manifest"], "pokeapi");
    assert_eq!(pipeline["source"]["config"]["page_size"], 200);
    assert_eq!(pipeline["destination"]["manifest"], "local");
    assert_eq!(pipeline["streams"][0]["name"], "pokemon");

    let manifest = read_yaml(MANIFEST_PATH);
    assert_eq!(manifest["kind"], "manifest");
    let workflow = read_yaml(WORKFLOW_PATH);
    assert!(
        workflow["on"]
            .as_object()
            .unwrap()
            .contains_key("pull_request")
    );
    assert!(workflow["jobs"]["validate"]["steps"].is_array());
}

#[cfg(all(feature = "http", feature = "localfs"))]
#[test]
fn inspection_never_prints_a_literal_pipeline_credential() {
    let repository = PipelinesRepository::new();
    let credential = "sensitive-inspection-fixture-73912";
    repository.write(
        "manifests/items/manifest.yaml",
        r#"
api_version: runnel/v1
kind: manifest
id: items
version: 1.0.0
base_url: https://example.test/
config_schema:
  type: object
  properties:
    credential: {type: string, secret: true}
streams:
  - name: items
    path: items
"#,
    );
    let path = "pipelines/invalid/pipeline.yaml";
    repository.write(
        path,
        &format!(
            r#"
api_version: runnel/v1
kind: pipeline
id: invalid
source:
  manifest: items
  config:
    credential: {credential}
destination:
  manifest: local
  config:
    path: data
    format: parquet
output:
  prefix: items/
  schema: {{type: object}}
streams:
  - name: items
    sync_mode: full_refresh
"#
        ),
    );
    for flags in [&["--json"][..], &[][..]] {
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(flags)
            .args(["inspect", "--file"])
            .arg(repository.0.join(path))
            .output()
            .unwrap();
        assert!(!String::from_utf8_lossy(&output.stdout).contains(credential));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(!stderr.contains(credential));
        assert!(stderr.contains("RNL-INLINE-SECRET"), "{stderr}");
        assert_eq!(output.status.code(), Some(2));
    }
}

#[test]
fn inspection_parse_errors_use_a_generic_message() {
    let repository = PipelinesRepository::new();
    let path = "pipelines/malformed/pipeline.yaml";
    repository.write(
        path,
        "kind: pipeline\nsource: {token: sensitive-malformed-fixture-73912",
    );
    for flags in [&["--json"][..], &[][..]] {
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(flags)
            .args(["inspect", "--file"])
            .arg(repository.0.join(path))
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        assert_eq!(
            String::from_utf8_lossy(&output.stderr),
            "RNL-INSPECT-PARSE-FAILED: Document could not be parsed.\n"
        );
    }
}
