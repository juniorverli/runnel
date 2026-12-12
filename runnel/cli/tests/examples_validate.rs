//! Representative connections and a serve project validate without network access.
#![cfg(all(feature = "gcs", feature = "http"))]

use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

const POKEAPI_CONNECTION: &str =
    include_str!("../../core/tests/fixtures/pokeapi/connections/pokeapi-example/connection.yaml");

/// A bundle in a temporary directory: `manifests/<id>/manifest.yaml` beside `connections/`.
struct FixtureDir(PathBuf);

impl FixtureDir {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("runnel-validate-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(path.join("connections")).unwrap();
        Self(path)
    }

    /// Writes a file under `connections/`, where a Connection finds the manifests of the bundle.
    fn write(&self, name: &str, contents: &str) -> PathBuf {
        let path = self.0.join("connections").join(name);
        fs::write(&path, contents).unwrap();
        path
    }

    fn manifest(&self, id: &str, contents: &str) {
        let dir = self.0.join("manifests").join(id);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("manifest.yaml"), contents).unwrap();
    }

    fn pokeapi() -> Self {
        let dir = Self::new();
        dir.manifest(
            "pokeapi",
            include_str!("../../../sources/pokeapi/manifest.yaml"),
        );
        dir
    }
}

impl Drop for FixtureDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn validate(flag: &str, path: &Path, json: bool) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    command.args(["validate", flag]).arg(path);
    if json {
        command.arg("--json");
    }
    command.output().expect("run the Runnel CLI")
}

fn assert_valid(output: &Output) {
    assert_eq!(
        output.status.code(),
        Some(0),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

/// The first diagnostic code of the JSON array a refused validation prints on stderr.
fn first_code(output: &Output) -> String {
    let diagnostics: Value = serde_json::from_slice(&output.stderr).unwrap_or_else(|error| {
        panic!(
            "stderr is not JSON ({error}): {}",
            String::from_utf8_lossy(&output.stderr)
        )
    });
    diagnostics[0]["code"]
        .as_str()
        .expect("the first diagnostic has a code")
        .to_owned()
}

fn assert_valid_or_not_compiled(flag: &str, path: &Path, compiled: bool) {
    let output = validate(flag, path, true);
    if compiled {
        assert_valid(&output);
        return;
    }
    assert_eq!(
        output.status.code(),
        Some(2),
        "stdout: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    let code = first_code(&output);
    assert!(
        code == "RNL-TYPE-NOT-COMPILED" || code == "RNL-SOURCE-TYPE-UNSUPPORTED",
        "unexpected diagnostic {code} for {}",
        path.display()
    );
}

#[test]
fn the_pokeapi_example_connection_validates() {
    let dir = FixtureDir::pokeapi();
    let connection = dir.write("connection.yaml", POKEAPI_CONNECTION);
    assert_valid(&validate("--connection", &connection, false));
}

type ServeEntry<'a> = (&'a str, &'a str, Option<u64>, Option<u64>, Option<&'a str>);

/// The serve project example hosts PokeAPI in one process.
#[test]
fn the_serve_project_example_validates() {
    let dir = FixtureDir::pokeapi();
    dir.write(
        "connection.yaml",
        &format!("{POKEAPI_CONNECTION}schedule: \"*/15 * * * *\"\n"),
    );
    let serve = dir.write(
        "serve.yaml",
        r#"api_version: runnel/v1
kind: serve
limits:
  max_concurrent_runs: 3
  shutdown_seconds: 9
classes:
  backfill:
    max_concurrent_runs: 1
connections:
  - connection: connection.yaml
"#,
    );
    let output = validate("--serve-project", &serve, true);
    assert_valid(&output);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let entries: Vec<ServeEntry<'_>> = report["connections"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| {
            (
                entry["connection_id"].as_str().unwrap(),
                entry["runner"].as_str().unwrap(),
                entry["cadence_seconds"].as_u64(),
                entry["phase_seconds"].as_u64(),
                entry["after"].as_str(),
            )
        })
        .collect();
    assert_eq!(
        entries,
        [("pokeapi-example", "runnel", Some(900), Some(0), None)]
    );
}

#[test]
fn the_postgres_example_connection_validates_or_names_the_missing_feature() {
    let dir = FixtureDir::new();
    dir.manifest(
        "postgres",
        include_str!("../../../sources/postgres/manifest.yaml"),
    );
    let connection = dir.write(
        "connection.yaml",
        r#"api_version: runnel/v1
kind: connection
id: orders-prod
source:
  manifest: postgres
  config:
    host: db.example.internal
    port: 5432
    database: commerce
    username: runnel_reader
    ssl_mode: verify-full
  secrets:
    password: projects/example/secrets/postgres-reader/versions/latest
destination:
  manifest: gcs
  config:
    bucket: replace-with-your-bucket
    format: parquet
streams:
  - name: orders
    sync_mode: incremental
    cursor_field: updated_id
output:
  prefix: postgres/orders/
  write_mode: append
  schema:
    type: object
    properties:
      id: { type: integer }
      updated_id: { type: integer }
      total: { type: number }
    required: [id, updated_id]
"#,
    );
    assert_valid_or_not_compiled("--connection", &connection, cfg!(feature = "postgres"));
}

#[test]
fn the_bigquery_example_connection_validates_or_names_the_missing_feature() {
    let dir = FixtureDir::pokeapi();
    let connection = dir.write(
        "connection.yaml",
        &POKEAPI_CONNECTION
            .replace(
                "  manifest: gcs\n  config:\n    bucket: replace-with-your-bucket\n    format: parquet\n",
                "  manifest: bigquery\n  config:\n    project_id: replace-with-your-gcp-project\n    dataset_id: runnel\n    location: US\n",
            )
            .replace("  prefix: pokeapi/", "  table_prefix: runnel"),
    );
    assert_valid_or_not_compiled("--connection", &connection, cfg!(feature = "bigquery"));
}

#[cfg(feature = "localfs")]
#[test]
fn the_local_openapi_example_bootstraps_and_validates() {
    let dir = FixtureDir::new();
    let out_dir = dir.0.join("repo");
    let data_dir = dir.0.join("data");
    let spec_path = dir.write(
        "openapi.yaml",
        r##"openapi: 3.0.3
info:
  title: Local Orders Example API
  version: 1.0.0
servers:
  - url: https://api.example.invalid/v1
components:
  securitySchemes:
    bearerAuth:
      type: http
      scheme: bearer
  schemas:
    Order:
      type: object
      required:
        - id
        - updated_at
      properties:
        id:
          type: string
        updated_at:
          type: string
          format: date-time
        total_cents:
          type: integer
          nullable: true
paths:
  /orders:
    get:
      operationId: listOrders
      parameters:
        - name: page
          in: query
          required: false
          schema:
            type: integer
      responses:
        "200":
          description: Paged orders list
          content:
            application/json:
              schema:
                type: object
                properties:
                  items:
                    type: array
                    items:
                      $ref: "#/components/schemas/Order"
                  next_page:
                    type: integer
                    nullable: true
"##,
    );
    let import_output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["manifest", "import", "--from", "openapi"])
        .arg(&spec_path)
        .arg("-o")
        .arg(out_dir.join("manifests/openapi/manifest.yaml"))
        .output()
        .unwrap();
    assert!(
        import_output.status.success(),
        "runnel manifest import --from openapi failed: {}",
        String::from_utf8_lossy(&import_output.stderr)
    );
    let init_output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args([
            "connection",
            "create",
            "--connection",
            "openapi",
            "--source",
            "openapi",
            "--destination",
            "local",
            "--destination-value",
        ])
        .arg(format!("path={}", data_dir.display()))
        // The command invents no reference: the secret the draft declares is named by the caller.
        .args(["--source-secret", "api_token=env:API_TOKEN"])
        .args(["--destination-value", "format=parquet", "--dir"])
        .arg(&out_dir)
        .arg("--yes")
        .output()
        .unwrap();
    assert!(
        init_output.status.success(),
        "runnel connection create failed: {}",
        String::from_utf8_lossy(&init_output.stderr)
    );
    let connection = out_dir.join("connections/openapi/connection.yaml");
    let validate_output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["validate", "--connection", connection.to_str().unwrap()])
        .output()
        .unwrap();
    assert_valid(&validate_output);
}
