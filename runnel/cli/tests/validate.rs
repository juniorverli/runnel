//! CLI subprocess tests. Each test that needs an adapter compiles only with the
//! Cargo features that provide it.
#![cfg_attr(not(feature = "airbyte-import"), allow(dead_code, unused_imports))]
// The project fixture shim also includes the legacy argument helpers.
#![allow(clippy::duplicate_mod)]

#[path = "../../../dev/test-fixtures/src/connection.rs"]
mod fixture_connection;

#[path = "support/legacy_args.rs"]
mod legacy_args;
#[path = "support/native.rs"]
mod native;
use std::{
    fs,
    path::PathBuf,
    process::Command,
    sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;
#[path = "support/project_args.rs"]
mod project_args;
#[cfg(all(feature = "gcs", feature = "http"))]
use std::path::Path;

static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

struct FixtureDir(PathBuf);

impl FixtureDir {
    fn new() -> Self {
        let serial = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("runnel-validation-{}-{serial}", std::process::id()));
        fs::create_dir_all(&path).expect("create fixture directory");
        Self(path)
    }

    fn write(&self, name: &str, bytes: &[u8]) -> PathBuf {
        let path = self.0.join(name);
        let converted = match std::str::from_utf8(bytes) {
            Ok(text) => native::native_text(text).into_bytes(),
            Err(_) => bytes.to_vec(),
        };
        fs::write(&path, converted).expect("write fixture");
        path
    }
}

impl Drop for FixtureDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn source_yaml(extra: &str) -> String {
    format!(
        r#"type: DeclarativeSource
check:
  type: CheckStream
  stream_names: [items]
streams:
  - type: DeclarativeStream
    name: items
    retriever:
      type: SimpleRetriever
      requester:
        type: HttpRequester
        url: https://example.invalid/items
        http_method: GET
        authenticator:
          type: NoAuth
      record_selector:
        type: RecordSelector
        extractor:
          type: DpathExtractor
          field_path: []
    schema_loader:
      type: InlineSchemaLoader
      schema: {{ type: object }}
{extra}version: 7.28.0
"#
    )
}

const CONNECTION: &str = "id: local-test\nstreams:\n  - name: items\n    sync_mode: full_refresh\n";
const DESTINATION: &str = "type: gcs\nbucket: example-bucket\nprefix: test/\nformat: avro\nwrite_mode: append\nschema: {type: object, additionalProperties: true}\n";

fn inputs(
    dir: &FixtureDir,
    source_name: &str,
    source: &[u8],
    connection: &[u8],
    destination: &[u8],
) -> (PathBuf, PathBuf, PathBuf) {
    (
        dir.write(source_name, source),
        dir.write("connection.yaml", connection),
        dir.write("destination.yaml", destination),
    )
}

fn command_with_legacy(args: Vec<String>) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_runnel"));
    command.args(legacy_args::expand(&args));
    command
}

/// A CLI invocation for a command that takes the legacy triple, through the document shim.
fn command_with_triple(
    command: &str,
    paths: &(PathBuf, PathBuf, PathBuf),
    extra: &[&str],
) -> Command {
    let mut args = vec![
        command.to_owned(),
        "--source".to_owned(),
        paths.0.to_string_lossy().into_owned(),
        "--connection".to_owned(),
        paths.1.to_string_lossy().into_owned(),
        "--destination".to_owned(),
        paths.2.to_string_lossy().into_owned(),
    ];
    args.extend(extra.iter().map(|argument| (*argument).to_owned()));
    command_with_legacy(args)
}

fn run_cli(paths: &(PathBuf, PathBuf, PathBuf)) -> std::process::Output {
    let args = vec![
        "validate".to_owned(),
        "--source".to_owned(),
        paths.0.to_string_lossy().into_owned(),
        "--connection".to_owned(),
        paths.1.to_string_lossy().into_owned(),
        "--destination".to_owned(),
        paths.2.to_string_lossy().into_owned(),
        "--json".to_owned(),
    ];
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(legacy_args::expand(&args))
        .output()
        .expect("run the Runnel CLI")
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn validate_names_the_streams_it_ignores_for_a_blocked_secret_with_the_cause() {
    let stream = |name: &str, authenticator: &str| {
        format!(
            "  - type: DeclarativeStream\n    name: {name}\n    retriever:\n      type: SimpleRetriever\n      requester:\n        type: HttpRequester\n        url: https://example.invalid/{name}\n        http_method: GET\n{authenticator}      record_selector:\n        type: RecordSelector\n        extractor:\n          type: DpathExtractor\n          field_path: []\n    schema_loader:\n      type: InlineSchemaLoader\n      schema: {{ type: object }}\n"
        )
    };
    let leaking = "        authenticator:\n          type: BearerAuthenticator\n          api_token: abcdef0123456789\n";
    let source = format!(
        "type: DeclarativeSource\ncheck:\n  type: CheckStream\n  stream_names: [items]\nstreams:\n{}{}version: 7.28.0\n",
        stream("items", ""),
        stream("leaky", leaking)
    );
    let dir = FixtureDir::new();
    let paths = inputs(
        &dir,
        "source.yaml",
        source.as_bytes(),
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["ignored_streams"]["count"], 1);
    let ignored = &report["ignored_streams"]["streams"][0];
    assert_eq!(ignored["name"], "leaky");
    assert_eq!(ignored["cause"], "secret_placement");
    assert_eq!(ignored["code"], "RNL-INLINE-SECRET");
    let plain = command_with_triple("validate", &paths, &[])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&plain.stdout);
    assert!(
        text.contains("Ignored 1 stream(s): leaky (secret_placement: RNL-INLINE-SECRET at /streams/1/retriever/requester/authenticator/api_token)"),
        "{text}"
    );
    // Selecting it is refused with the registered code that names the stream and the cause.
    let selected = dir.write(
        "leaky.yaml",
        b"id: local-test\nstreams:\n  - name: leaky\n    sync_mode: full_refresh\n",
    );
    let refused = run_cli(&(paths.0.clone(), selected, paths.2.clone()));
    assert!(!refused.status.success());
    let diagnostics: Vec<Value> = serde_json::from_slice(&refused.stderr).unwrap();
    assert_eq!(diagnostics[0]["code"], "RNL-MANIFEST-STREAM-UNSUPPORTED");
    assert!(diagnostics[0]["path"].as_str().unwrap().contains("leaky"));
}

#[cfg(feature = "airbyte-import")]
#[cfg(feature = "http")]
#[test]
fn an_unknown_destination_is_refused_as_a_manifest_this_build_does_not_have() {
    let dir = FixtureDir::new();
    let paths = inputs(
        &dir,
        "source.yaml",
        source_yaml("").as_bytes(),
        CONNECTION.as_bytes(),
        b"type: unknown_test_destination\n",
    );
    let direct = run_cli(&paths);
    assert!(!direct.status.success());
    let diagnostics: Vec<Value> = serde_json::from_slice(&direct.stderr).unwrap();
    let unsupported = diagnostics
        .iter()
        .find(|error| error["code"] == "RNL-MANIFEST-NOT-FOUND")
        .unwrap();
    assert_eq!(unsupported["path"], "/destination/manifest");
    // The destinations a Connection can name are the compiled ones, and the message says so.
    assert_eq!(
        unsupported["message"],
        "No destination has this id: destinations are compiled into the binary."
    );
}

/// The destination digest of a report: the SHA-256 of the destination block's values.
#[cfg(all(feature = "gcs", feature = "http"))]
fn assert_is_sha256(value: &Value) {
    let text = value.as_str().expect("a digest");
    assert!(
        text.len() == 64 && text.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "{text}"
    );
}

/// A removed destination type is refused as an unknown type, with the diagnostic of any type this
/// build does not register, before any effect.
#[cfg(feature = "http")]
fn assert_removed_destination_type_is_refused(kind: &str, document: &str) {
    let dir = FixtureDir::new();
    let paths = inputs(
        &dir,
        "source.yaml",
        source_yaml("").as_bytes(),
        CONNECTION.as_bytes(),
        document.as_bytes(),
    );
    let direct = run_cli(&paths);
    assert!(!direct.status.success(), "{kind} is refused");
    let diagnostics: Vec<Value> = serde_json::from_slice(&direct.stderr).unwrap();
    assert!(
        diagnostics
            .iter()
            .any(|error| error["code"] == "RNL-MANIFEST-NOT-FOUND"
                && error["path"] == "/destination/manifest"),
        "{kind}: RNL-MANIFEST-NOT-FOUND expected, got {diagnostics:?}"
    );
    assert!(
        diagnostics.iter().all(|error| {
            error["code"] != "RNL-TYPE-NOT-COMPILED"
                || !error["message"]
                    .as_str()
                    .unwrap_or_default()
                    .contains(&format!("`{kind}`"))
        }),
        "{kind} is a removed type, not a compiled-out adapter"
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(feature = "http")]
#[test]
fn removed_starrocks_destination_is_refused_as_an_unknown_type() {
    assert_removed_destination_type_is_refused(
        "starrocks",
        "type: starrocks\nendpoint: http://127.0.0.1:9\nbackend_origins: [http://127.0.0.1:9]\ndatabase: fixture\ntable: raw_records\nwrite_mode: append\n",
    );
}

/// The Amazon S3 destination is a compiled-in adapter now, so a build without its feature refuses the
/// type as one it left out, naming the feature, and not as an unknown type.
#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "http", not(feature = "s3")))]
#[test]
fn s3_destination_is_refused_as_not_compiled_in_a_build_without_its_feature() {
    let dir = FixtureDir::new();
    let paths = inputs(
        &dir,
        "source.yaml",
        source_yaml("").as_bytes(),
        CONNECTION.as_bytes(),
        b"type: s3\nbucket: fixture-bucket\nregion: us-east-1\nformat: avro\nwrite_mode: append\nschema: {type: object}\n",
    );
    let direct = run_cli(&paths);
    assert!(!direct.status.success());
    let diagnostics: Vec<Value> = serde_json::from_slice(&direct.stderr).unwrap();
    let refusal = diagnostics
        .iter()
        .find(|error| error["code"] == "RNL-TYPE-NOT-COMPILED")
        .unwrap_or_else(|| panic!("RNL-TYPE-NOT-COMPILED expected, got {diagnostics:?}"));
    assert!(
        refusal["message"]
            .as_str()
            .unwrap_or_default()
            .contains("`s3`")
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn an_iceberg_table_with_avro_is_refused_offline_in_the_default_build() {
    let destination = "type: gcs\nbucket: example-bucket\nformat: avro\nwrite_mode: append\ntable: iceberg\nschema: {type: object}\niceberg:\n  catalog:\n    type: biglake\n    uri: https://biglake.googleapis.com/iceberg/v1/restcatalog\n    warehouse: bl://projects/PROJECT/catalogs/CATALOG\n  namespace: raw\n  table: example_records\n";
    let dir = FixtureDir::new();
    let paths = inputs(
        &dir,
        "source.yaml",
        source_yaml("").as_bytes(),
        CONNECTION.as_bytes(),
        destination.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(!output.status.success());
    let diagnostics: Vec<Value> = serde_json::from_slice(&output.stderr).unwrap();
    let refused = diagnostics
        .iter()
        .find(|error| error["code"] == "RNL-DESTINATION-ICEBERG-FORMAT-INVALID")
        .expect("the Avro format is refused by the Iceberg table rules");
    assert_eq!(
        refused["message"],
        "An Iceberg table writes Parquet data files."
    );
    assert!(
        diagnostics
            .iter()
            .all(|error| error["code"] != "RNL-DESTINATION-TABLE-INVALID"),
        "the registered table format owns the name, so no unknown-table refusal"
    );
}

/// A bundle that holds one source manifest under `manifests/<id>/`, as `source describe` reads it.
fn bundle_with(dir: &FixtureDir, id: &str, bytes: &[u8]) -> PathBuf {
    fs::create_dir_all(dir.0.join("connections")).unwrap();
    let folder = dir.0.join("manifests").join(id);
    fs::create_dir_all(&folder).unwrap();
    fs::write(folder.join("manifest.yaml"), bytes).unwrap();
    dir.0.clone()
}

#[test]
fn source_describe_names_the_values_of_a_manifest_without_connection_or_destination_files() {
    let manifest = "api_version: runnel/v1\nkind: manifest\nid: example\nversion: 1.0.0\nbase_url: https://api.example.invalid\nconfig_schema:\n  type: object\n  required: [api_key]\n  properties:\n    api_key: {type: string, secret: true}\n    region: {type: string, default: west}\nstreams:\n  - name: items\n    path: /items\n    records_path: [items]\n    schema: {type: object}\n";
    {
        let (name, text) = ("native", manifest);
        let dir = FixtureDir::new();
        let bundle = bundle_with(&dir, name, text.as_bytes());
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["source", "describe", name, "--json", "--dir"])
            .arg(&bundle)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty());
        let described: Value = serde_json::from_slice(&output.stdout).unwrap();
        let values = described["values"].as_array().unwrap();
        let named = |value: &str| values.iter().find(|entry| entry["name"] == value).unwrap();
        assert_eq!(named("api_key")["required"], true, "{name}");
        assert_eq!(named("api_key")["secret"], true, "{name}");
        assert_eq!(named("region")["default"], "west", "{name}");
    }
}

/// A destination type that exists but this build left out is described as unavailable and names the
/// Cargo feature that would compile it.
#[cfg(not(feature = "gcs"))]
#[test]
fn destination_describe_reports_a_gcs_destination_the_build_leaves_out() {
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["destination", "describe", "gcs", "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    let described: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(described["available"], false);
    assert_eq!(described["feature"], "gcs");
}

#[cfg(feature = "gcs")]
#[test]
fn destination_specification_declares_the_gcs_fields_and_every_native_write_mode() {
    let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(["destination", "describe", "gcs", "--json"])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(output.stderr.is_empty());
    let described: Value = serde_json::from_slice(&output.stdout).unwrap();
    let native_spec = &described["specification"];
    let native_schema = &native_spec["connection_specification"];
    for field in [
        "type",
        "bucket",
        "prefix",
        "format",
        "schema",
        "reject_empty_overwrite",
    ] {
        assert!(native_schema["properties"][field].is_object(), "{field}");
    }
    for mode in ["append", "overwrite", "append_deduped", "overwrite_deduped"] {
        assert!(
            native_schema["properties"]["write_mode"]["enum"]
                .as_array()
                .unwrap()
                .contains(&serde_json::json!(mode))
        );
    }
    assert!(
        native_schema["properties"]["column_profile"]
            .get("default")
            .is_none()
    );
    assert_eq!(
        native_schema["properties"]["format"]["enum"],
        serde_json::json!(["avro", "parquet", "csv", "orc"])
    );
    assert!(
        native_schema["required"]
            .as_array()
            .unwrap()
            .contains(&serde_json::json!("schema"))
    );
}

#[cfg(all(feature = "http", any(feature = "gcs", feature = "localfs")))]
fn assert_single_matching_source_observation(stderr: &[u8]) {
    let text = std::str::from_utf8(stderr).unwrap();
    let lines = text.lines().collect::<Vec<_>>();
    assert_eq!(lines.len(), 1, "unexpected stderr: {text}");
    let observations: Value = serde_json::from_str(
        lines[0]
            .strip_prefix("Source schema observations: ")
            .expect("schema counts use a separate diagnostic line"),
    )
    .unwrap();
    assert_eq!(
        observations,
        serde_json::json!({"items": {
            "examined": 1, "matching": 1, "mismatching": 0
        }}),
        "only safe per-stream counters may be printed"
    );
}

// The command takes no destination, so the test shim names one of the types a build can compile:
// `local` or `gcs`.
#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "http", any(feature = "gcs", feature = "localfs")))]
#[test]
fn native_read_emits_the_records_of_the_source() {
    let dir = FixtureDir::new();
    let (url, certificate, server) = tls_fixture(1);
    let source = dir.write(
        "source.yaml",
        source_yaml("")
            .replace("https://example.invalid/items", &url)
            .as_bytes(),
    );
    let connection = dir.write("connection.yaml", CONNECTION.as_bytes());
    let certificate_path = dir.write("test-ca.pem", &certificate);
    let output = command_with_legacy(vec![
        "read".to_owned(),
        "--source".to_owned(),
        source.to_string_lossy().into_owned(),
        "--connection".to_owned(),
        connection.to_string_lossy().into_owned(),
    ])
    .env("RUNNEL_TEST_CA_CERT", &certificate_path)
    .output()
    .unwrap();

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_single_matching_source_observation(&output.stderr);
    let lines = String::from_utf8(output.stdout).unwrap();
    let messages = lines
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0]["record"]["stream"], "items");
    assert_eq!(
        messages[0]["record"]["data"],
        serde_json::json!({"id":1,"ok":true})
    );
    assert_eq!(messages[1]["state"]["streams"], serde_json::json!({}));
    assert!(server.join().unwrap());
}

// The command takes no destination, so the test shim names one of the types a build can compile:
// `local` or `gcs`.
#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "http", any(feature = "gcs", feature = "localfs")))]
#[test]
fn native_check_and_dry_run_exercise_the_source() {
    let dir = FixtureDir::new();
    let (url, certificate, server) = tls_fixture(2);
    let source = dir.write(
        "source.yaml",
        source_yaml("")
            .replace("https://example.invalid/items", &url)
            .as_bytes(),
    );
    let connection = dir.write("connection.yaml", CONNECTION.as_bytes());
    let certificate_path = dir.write("test-ca.pem", &certificate);

    for operation in ["check", "dry-run"] {
        let output = command_with_legacy(vec![
            (*operation).to_owned(),
            "--source".to_owned(),
            source.to_string_lossy().into_owned(),
            "--connection".to_owned(),
            connection.to_string_lossy().into_owned(),
        ])
        .env("RUNNEL_TEST_CA_CERT", &certificate_path)
        .output()
        .unwrap();
        assert!(
            output.status.success(),
            "{operation}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.stderr.is_empty());
        assert!(String::from_utf8_lossy(&output.stdout).contains("No data persisted."));
    }
    assert!(server.join().unwrap());
}

// The command takes no destination, so the test shim names one of the types a build can compile:
// `local` or `gcs`.
#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "http", any(feature = "gcs", feature = "localfs")))]
#[test]
fn native_discover_lists_the_streams_of_the_source() {
    let dir = FixtureDir::new();
    let source = dir.write("source.yaml", source_yaml("").as_bytes());
    let connection = dir.write("connection.yaml", CONNECTION.as_bytes());
    let output = command_with_legacy(vec![
        "discover".to_owned(),
        "--source".to_owned(),
        source.to_string_lossy().into_owned(),
        "--connection".to_owned(),
        connection.to_string_lossy().into_owned(),
    ])
    .output()
    .unwrap();

    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.stderr.is_empty());
    let catalog: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(catalog["streams"][0]["name"], "items");
    assert_eq!(catalog["streams"][0]["json_schema"]["type"], "object");
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn run_and_serve_fail_closed_when_packaged_connection_digest_mismatches() {
    let dir = FixtureDir::new();
    let paths = inputs(
        &dir,
        "source.yaml",
        source_yaml("").as_bytes(),
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let wrong_digest = "0".repeat(64);

    let run = command_with_triple("run", &paths, &["--json"])
        .env("RUNNEL_CONNECTION_CONFIG_SHA256", &wrong_digest)
        .output()
        .expect("run the CLI with an incorrect packaged-config digest");
    assert_eq!(run.status.code(), Some(2));
    let run_report: Value = serde_json::from_slice(&run.stderr).unwrap();
    assert_eq!(run_report["code"], "RNL-RUN-CONNECTION-CONFIG-MISMATCH");

    let serve = command_with_triple("serve", &paths, &["--bind", "127.0.0.1", "--port", "0"])
        .env("RUNNEL_CONNECTION_CONFIG_SHA256", &wrong_digest)
        .output()
        .expect("start the Service with an incorrect packaged-config digest");
    assert_eq!(serve.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&serve.stderr)
            .contains("connection config does not match its schedule configuration")
    );
}

#[cfg(all(feature = "gcs", feature = "http"))]
fn run_cli_run(paths: &(PathBuf, PathBuf, PathBuf)) -> std::process::Output {
    let args = vec![
        "run".to_owned(),
        "--source".to_owned(),
        paths.0.to_string_lossy().into_owned(),
        "--connection".to_owned(),
        paths.1.to_string_lossy().into_owned(),
        "--destination".to_owned(),
        paths.2.to_string_lossy().into_owned(),
        "--json".to_owned(),
    ];
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(legacy_args::expand(&args))
        .output()
        .expect("run the Runnel CLI")
}

#[cfg(all(feature = "bigquery", feature = "http"))]
#[test]
fn bigquery_project_validates_and_run_serve_require_control_bucket_before_cloud_effects() {
    let dir = FixtureDir::new();
    // A native manifest: this test runs in builds without the Airbyte importer.
    dir.write(
        "source.yaml",
        b"api_version: runnel/v1\nkind: manifest\nid: test-source\nversion: 0.1.0\nbase_url: https://example.invalid/\ncheck: {stream_names: [items]}\nstreams:\n  - name: items\n    path: items\n    records_path: []\n    schema: {type: object}\n",
    );
    dir.write("connection.yaml", CONNECTION.as_bytes());
    dir.write(
        "bigquery.yaml",
        b"type: bigquery\nproject_id: demo-project\ndataset_id: analytics\nlocation: US\ntable_prefix: runnel\nwrite_mode: append\nschema: {type: object, properties: {id: {type: integer}}}\n",
    );
    let project = dir.write(
        "runnel.yaml",
        b"api_version: runnel/v1\nsource: {id: test, manifest: source.yaml}\nconnection: connection.yaml\ndestination: {type: bigquery, config: bigquery.yaml}\n",
    );

    let validate =
        project_args::command(&["validate", "--project", project.to_str().unwrap(), "--json"])
            .output()
            .expect("validate the BigQuery project offline");
    assert_eq!(validate.status.code(), Some(0));
    let report: Value = serde_json::from_slice(&validate.stdout).unwrap();
    assert_eq!(report["selected_streams"], 1);

    let run = project_args::command(&["run", "--project", project.to_str().unwrap(), "--json"])
        .env("RUNNEL_CONTROL_BUCKET", "bad bucket")
        .output()
        .expect("reject BigQuery execution without its state bucket");
    assert_eq!(run.status.code(), Some(2));
    let diagnostic: Value = serde_json::from_slice(&run.stderr).unwrap();
    assert_eq!(diagnostic["code"], "control_bucket_invalid");
    assert!(run.stdout.is_empty());

    let serve = project_args::command(&[
        "serve",
        "--project",
        project.to_str().unwrap(),
        "--bind",
        "127.0.0.1",
        "--port",
        "0",
    ])
    .env("RUNNEL_CONTROL_BUCKET", "bad bucket")
    .output()
    .expect("reject BigQuery Service without its state bucket");
    assert_eq!(serve.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&serve.stderr).contains("requires a valid RUNNEL_CONTROL_BUCKET")
    );
    assert!(serve.stdout.is_empty());
}

#[cfg(feature = "http")]
fn parse_diagnostics(output: &std::process::Output) -> Vec<Value> {
    serde_json::from_slice(&output.stderr).expect("diagnostics are JSON")
}

#[test]
#[cfg(all(feature = "gcs", feature = "http"))]
fn run_rejects_invalid_configuration_before_creating_effect_adapters() {
    let dir = FixtureDir::new();
    let paths = inputs(
        &dir,
        "manifest.yaml",
        b"type: NotADeclarativeSource\n",
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli_run(&paths);
    assert_eq!(output.status.code(), Some(2));
    assert!(output.stdout.is_empty());
    let error: Value = serde_json::from_slice(&output.stderr).expect("run errors are JSON");
    assert_eq!(error["code"], "configuration_invalid");
    assert!(error.get("run_id").is_none());
}

#[cfg(all(feature = "http", any(feature = "gcs", feature = "localfs")))]
fn tls_fixture(requests: usize) -> (String, Vec<u8>, std::thread::JoinHandle<bool>) {
    tls_fixture_with_body(requests, b"{\"id\":1,\"ok\":true}")
}

#[cfg(all(feature = "http", any(feature = "gcs", feature = "localfs")))]
fn tls_fixture_with_body(
    requests: usize,
    response_body: &'static [u8],
) -> (String, Vec<u8>, std::thread::JoinHandle<bool>) {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let pem = certificate.cert.pem();
    let key = rustls::pki_types::PrivatePkcs8KeyDer::from(certificate.signing_key.serialize_der());
    let config = Arc::new(
        rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![certificate.cert.der().clone()], key.into())
        .unwrap(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!(
        "https://localhost:{}/items",
        listener.local_addr().unwrap().port()
    );
    let server = thread::spawn(move || {
        for _ in 0..requests {
            let (socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let connection = rustls::ServerConnection::new(config.clone()).unwrap();
            let mut tls = rustls::StreamOwned::new(connection, socket);
            let mut request = Vec::new();
            let mut byte = [0; 1];
            while !request.ends_with(b"\r\n\r\n") {
                if tls.read_exact(&mut byte).is_err() {
                    return false;
                }
                request.push(byte[0]);
                if request.len() > 8192 {
                    return false;
                }
            }
            let headers = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                response_body.len()
            );
            if tls
                .write_all(headers.as_bytes())
                .and_then(|()| tls.write_all(response_body))
                .and_then(|()| tls.flush())
                .is_err()
            {
                return false;
            }
        }
        true
    });
    (url, pem.into_bytes(), server)
}

#[cfg(all(feature = "gcs", feature = "http"))]
fn sha256(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    hex::encode(Sha256::digest(bytes))
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn validate_reports_the_digests_of_its_documents_without_rewriting_the_source() {
    let dir = FixtureDir::new();
    fs::create_dir_all(dir.0.join("sources/pokeapi")).unwrap();
    fs::create_dir_all(dir.0.join("connections")).unwrap();
    fs::create_dir_all(dir.0.join("destinations/gcs")).unwrap();
    let source = dir.write("sources/pokeapi/manifest.yaml", source_yaml("").as_bytes());
    let source_bytes = fs::read(&source).unwrap();
    let connection = dir.write("connections/pokeapi.yaml", CONNECTION.as_bytes());
    let destination = dir.write("destinations/gcs/destination.yaml", DESTINATION.as_bytes());
    let direct = run_cli(&(source.clone(), connection.clone(), destination.clone()));
    assert!(
        direct.status.success(),
        "{}",
        String::from_utf8_lossy(&direct.stderr)
    );
    let report: Value = serde_json::from_slice(&direct.stdout).unwrap();
    assert_eq!(report["source_sha256"], sha256(&source_bytes));
    let (manifest_doc, connection_doc) = legacy_args::last_documents().unwrap();
    assert_eq!(
        report["connection_sha256"],
        sha256(&fs::read(connection_doc).unwrap())
    );
    assert_eq!(fs::read(manifest_doc).unwrap(), source_bytes);
    assert_is_sha256(&report["destination_sha256"]);
    assert_eq!(fs::read(source).unwrap(), source_bytes);
}

/// The code that refuses an expression the manifest subset does not accept: the
/// unsupported-component code, or `RNL-TEMPLATE-UNSUPPORTED` for a template the engine's supported
/// set leaves out.
#[cfg(all(feature = "gcs", feature = "http"))]
fn unsupported_template_code(code: &Value) -> bool {
    code == "RNL-MANIFEST-COMPONENT-UNSUPPORTED" || code == "RNL-TEMPLATE-UNSUPPORTED"
}

#[test]
fn missing_required_source_configuration_fails_offline() {
    let dir = FixtureDir::new();
    let mut source: Value = serde_saphyr::from_str(&source_yaml("")).unwrap();
    source["spec"] = serde_json::json!({"connection_specification":{"type":"object","required":["start"],"properties":{"start":{"type":"string"}}}});
    let paths = inputs(
        &dir,
        "source.json",
        &serde_json::to_vec(&source).unwrap(),
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    assert!(!run_cli(&paths).status.success());
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn cli_validates_yaml_and_json_and_returns_provenance_without_external_effects() {
    let dir = FixtureDir::new();
    // The manifest the importer makes from the fixture, written once as YAML and once as JSON.
    let manifest: Value = serde_json::from_str(&native::native_text(&source_yaml(""))).unwrap();
    let yaml = serde_saphyr::to_string(&manifest).unwrap();
    let yaml_inputs = inputs(
        &dir,
        "source.yaml",
        yaml.as_bytes(),
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let yaml_output = run_cli(&yaml_inputs);
    assert!(
        yaml_output.status.success(),
        "{}",
        String::from_utf8_lossy(&yaml_output.stderr)
    );
    let yaml_report: Value = serde_json::from_slice(&yaml_output.stdout).unwrap();
    assert_eq!(yaml_report["selected_streams"], 1);
    assert_eq!(yaml_report["source_sha256"], sha256(yaml.as_bytes()));
    let (_, connection_doc) = legacy_args::last_documents().unwrap();
    assert_eq!(
        yaml_report["connection_sha256"],
        sha256(&fs::read(connection_doc).unwrap())
    );
    assert_is_sha256(&yaml_report["destination_sha256"]);

    let json_source = serde_json::to_vec(&manifest).unwrap();
    let json_inputs = inputs(
        &dir,
        "source.json",
        &json_source,
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let json_output = run_cli(&json_inputs);
    assert!(
        json_output.status.success(),
        "{}",
        String::from_utf8_lossy(&json_output.stderr)
    );
    let json_report: Value = serde_json::from_slice(&json_output.stdout).unwrap();
    assert_eq!(json_report["source_sha256"], sha256(&json_source));
    let (_, connection_doc) = legacy_args::last_documents().unwrap();
    assert_eq!(
        json_report["connection_sha256"],
        sha256(&fs::read(connection_doc).unwrap())
    );
    // The destination digest is of the destination block's values, the same in both runs.
    assert_eq!(
        json_report["destination_sha256"],
        yaml_report["destination_sha256"]
    );
    assert_eq!(
        yaml_report["source_semantic_sha256"],
        json_report["source_semantic_sha256"]
    );
    assert_ne!(yaml_report["source_sha256"], json_report["source_sha256"]);
    assert_eq!(
        yaml_report["cursor_definition_sha256"],
        json_report["cursor_definition_sha256"]
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn bucket_preflight_rejects_invalid_names_without_echoing_or_rewriting_them() {
    let dir = FixtureDir::new();
    let source = source_yaml("");
    let long_name = "length-canary".repeat(6);
    for (bucket, expected_code) in [
        (
            "gs://sensitive-bucket-canary/path",
            "RNL-DESTINATION-BUCKET-INVALID",
        ),
        ("192.168.5.4", "RNL-DESTINATION-BUCKET-INVALID"),
        ("my_google_bucket", "RNL-DESTINATION-BUCKET-INVALID"),
        (long_name.as_str(), "RNL-DESTINATION-BUCKET-INVALID"),
        // The destination manifest's `config_schema` refuses an empty name before the adapter.
        ("", "RNL-VALUE-INVALID"),
        ("   ", "RNL-DESTINATION-BUCKET-REQUIRED"),
    ] {
        let mut destination: Value = serde_saphyr::from_str(DESTINATION).unwrap();
        destination["bucket"] = Value::String(bucket.into());
        let bytes = serde_json::to_vec(&destination).unwrap();
        let paths = inputs(
            &dir,
            "source.yaml",
            source.as_bytes(),
            CONNECTION.as_bytes(),
            &bytes,
        );
        let output = run_cli(&paths);
        assert_eq!(output.status.code(), Some(2));
        assert!(output.stdout.is_empty());
        let diagnostics = parse_diagnostics(&output);
        assert!(
            diagnostics.iter().any(|item| item["code"] == expected_code
                && item["document"] == "connection"
                && item["path"] == "/destination/config/bucket"),
            "{bucket:?}: {diagnostics:?}"
        );
        let text_output = command_with_triple("validate", &paths, &[])
            .output()
            .unwrap();
        assert_eq!(text_output.status.code(), Some(2));
        assert!(text_output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&text_output.stderr).contains(expected_code));
        if !bucket.trim().is_empty() {
            assert!(!String::from_utf8_lossy(&output.stderr).contains(bucket));
            assert!(!String::from_utf8_lossy(&text_output.stderr).contains(bucket));
        }
        assert_eq!(fs::read(&paths.2).unwrap(), bytes);
    }
    for bucket in ["data_archive", "test.example.com"] {
        let destination = DESTINATION.replace("example-bucket", bucket);
        let paths = inputs(
            &dir,
            "source.yaml",
            source.as_bytes(),
            CONNECTION.as_bytes(),
            destination.as_bytes(),
        );
        assert!(run_cli(&paths).status.success());
    }
}

#[cfg(feature = "airbyte-import")]
#[cfg(feature = "http")]
#[test]
fn invalid_selection_is_actionable_and_rejected_before_any_adapter_is_created() {
    let dir = FixtureDir::new();
    let source = source_yaml("");
    let connection = "id: local-test\nstreams:\n  - name: missing\n    sync_mode: incremental\n";
    let paths = inputs(
        &dir,
        "source.yaml",
        source.as_bytes(),
        connection.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    assert_eq!(output.status.code(), Some(2));
    let diagnostics = parse_diagnostics(&output);
    assert!(
        diagnostics
            .iter()
            .any(|item| item["code"] == "RNL-STREAM-UNDECLARED")
    );
    assert!(diagnostics.iter().any(|item| item["path"] == "/streams/0"));

    let empty_connection = "id: local-test\nstreams: []\n";
    let empty = inputs(
        &dir,
        "source.yaml",
        source.as_bytes(),
        empty_connection.as_bytes(),
        DESTINATION.as_bytes(),
    );
    assert!(
        parse_diagnostics(&run_cli(&empty))
            .iter()
            .any(|item| item["code"] == "RNL-STREAM-SELECTION-REQUIRED")
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn unsupported_connection_and_destination_fields_are_not_silently_ignored() {
    let dir = FixtureDir::new();
    let source = source_yaml("");
    // A document's own unknown fields are reported before the composed configuration loads, so
    // each document is checked on its own.
    let connection = CONNECTION.replace("id:", "idd:");
    let paths = inputs(
        &dir,
        "source.yaml",
        source.as_bytes(),
        connection.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(!output.status.success());
    let diagnostics = parse_diagnostics(&output);
    assert_eq!(diagnostics[0]["code"], "RNL-DOCUMENT-UNKNOWN-FIELD");
    assert!(diagnostics.iter().any(|diagnostic| {
        diagnostic["document"] == "connection" && diagnostic["path"] == "/idd"
    }));

    let destination = DESTINATION.replace("format: avro", "format: avro\nparititioning: day");
    let paths = inputs(
        &dir,
        "source.yaml",
        source.as_bytes(),
        CONNECTION.as_bytes(),
        destination.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(!output.status.success());
    let diagnostics = parse_diagnostics(&output);
    assert_eq!(
        diagnostics[0]["code"], "RNL-VALUE-UNKNOWN",
        "{diagnostics:?}"
    );
    assert!(diagnostics.iter().any(|diagnostic| {
        diagnostic["document"] == "connection"
            && diagnostic["path"] == "/destination/config/parititioning"
    }));
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn a_connection_may_set_its_run_limits_within_their_bounds() {
    let dir = FixtureDir::new();
    let source = source_yaml("");
    let valid = format!(
        "{CONNECTION}limits:\n  max_requests: 10000\n  max_pages: 10000\n  max_records: 1000000\n  max_partitions: 10000\n  max_retries: 0\n  deadline_seconds: 3300\n"
    );
    let paths = inputs(
        &dir,
        "source.yaml",
        source.as_bytes(),
        valid.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );

    for (limits, path) in [
        ("limits: 10", "/limits"),
        ("limits:\n  max_requests: 10001", "/limits/max_requests"),
        (
            "limits:\n  deadline_seconds: 10",
            "/limits/deadline_seconds",
        ),
        ("limits:\n  max_records: -1", "/limits/max_records"),
        ("limits:\n  max_pages: 1.5", "/limits/max_pages"),
        ("limits:\n  max_pagez: 10", "/limits/max_pagez"),
        ("limits:\n  max_requests: 0", "/limits/max_requests"),
        ("limits:\n  max_retries: 1001", "/limits/max_retries"),
        (
            "limits:\n  max_response_bytes: 33554433",
            "/limits/max_response_bytes",
        ),
        (
            "limits:\n  max_total_bytes: 17179869185",
            "/limits/max_total_bytes",
        ),
        (
            "limits:\n  max_retry_delay_seconds: 3601",
            "/limits/max_retry_delay_seconds",
        ),
        ("limits:\n  max_pages: null", "/limits/max_pages"),
        ("limits:\n  max_pages: \"100\"", "/limits/max_pages"),
    ] {
        let connection = format!("{CONNECTION}{limits}\n");
        let paths = inputs(
            &dir,
            "source.yaml",
            source.as_bytes(),
            connection.as_bytes(),
            DESTINATION.as_bytes(),
        );
        let diagnostics = parse_diagnostics(&run_cli(&paths));
        assert!(
            diagnostics.iter().any(|diagnostic| {
                diagnostic["code"] == "RNL-CONNECTION-LIMITS-INVALID" && diagnostic["path"] == path
            }),
            "{limits}: {diagnostics:?}"
        );
    }
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn duplicate_selection_and_incremental_overwrite_are_both_rejected() {
    let dir = FixtureDir::new();
    let source = source_yaml("");
    let connection = "id: local-test\nstreams:\n  - {name: items, sync_mode: incremental}\n  - {name: items, sync_mode: incremental}\n";
    let destination = "type: gcs\nbucket: example-bucket\nformat: parquet\nwrite_mode: overwrite\nschema: {type: object}\n";
    let paths = inputs(
        &dir,
        "source.yaml",
        source.as_bytes(),
        connection.as_bytes(),
        destination.as_bytes(),
    );
    let diagnostics = parse_diagnostics(&run_cli(&paths));
    let codes: Vec<_> = diagnostics
        .iter()
        .filter_map(|d| d["code"].as_str())
        .collect();
    assert!(codes.contains(&"RNL-STREAM-DUPLICATE"));
    assert!(codes.contains(&"RNL-SYNC-DESTINATION-INCOMPATIBLE"));
}

// The run reaches a success only when the destination is compiled in, so this check needs `gcs`.
#[cfg(feature = "http")]
#[test]
fn yaml_duplicate_keys_and_invalid_utf8_are_rejected_without_echoing_input() {
    let dir = FixtureDir::new();
    let source = source_yaml("");
    let duplicate = inputs(
        &dir,
        "source.yaml",
        source.as_bytes(),
        b"id: safe\nid: secret-canary\nstreams: []\n",
        DESTINATION.as_bytes(),
    );
    let duplicate_output = run_cli(&duplicate);
    assert!(
        parse_diagnostics(&duplicate_output)
            .iter()
            .any(|d| d["code"] == "RNL-DOCUMENT-MALFORMED")
    );
    assert!(!String::from_utf8_lossy(&duplicate_output.stderr).contains("secret-canary"));

    let invalid_utf8 = inputs(
        &dir,
        "source.yaml",
        &[0xff, 0xfe],
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    assert!(
        parse_diagnostics(&run_cli(&invalid_utf8))
            .iter()
            .any(|d| d["code"] == "RNL-DOCUMENT-INVALID-UTF8")
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn source_bytes_remain_unchanged_after_cli_validation() {
    let dir = FixtureDir::new();
    let source = source_yaml("");
    let source_path = dir.write("source.yaml", source.as_bytes());
    let before = fs::read(&source_path).unwrap();
    let paths = (
        source_path.clone(),
        dir.write("connection.yaml", CONNECTION.as_bytes()),
        dir.write("destination.yaml", DESTINATION.as_bytes()),
    );
    assert!(run_cli(&paths).status.success());
    assert_eq!(fs::read(Path::new(&source_path)).unwrap(), before);
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn dry_run_and_source_check_subprocesses_use_https_and_emit_safe_reports() {
    let dir = FixtureDir::new();
    let (url, certificate, server) = tls_fixture(2);
    let source = source_yaml("").replace("https://example.invalid/items", &url);
    let paths = inputs(
        &dir,
        "source.yaml",
        source.as_bytes(),
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let certificate_path = dir.write("test-ca.pem", &certificate);
    for command in ["dry-run", "check"] {
        let output = command_with_triple(command, &paths, &["--json"])
            .env("RUNNEL_TEST_CA_CERT", &certificate_path)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["requests"], 1);
        assert_eq!(report["pages"], 1);
        assert!(!String::from_utf8_lossy(&output.stdout).contains(&url));
        assert!(!String::from_utf8_lossy(&output.stdout).contains("\"id\""));
    }
    assert!(server.join().unwrap());
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn validate_accepts_the_transformations_and_record_filter_that_compile_accepts() {
    let dir = FixtureDir::new();
    let source = source_yaml("")
        .replace(
            "          field_path: []\n",
            "          field_path: []\n        record_filter:\n          type: RecordFilter\n          condition: \"{{ record['id'] > 0 }}\"\n",
        )
        .replace(
            "    schema_loader:",
            "    transformations:\n      - type: AddFields\n        fields:\n          - type: AddedFieldDefinition\n            path: [copied_id]\n            value: \"{{ record['id'] }}\"\n    schema_loader:",
        );
    let paths = inputs(
        &dir,
        "source.yaml",
        source.as_bytes(),
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn validate_accepts_file_decoders_that_compile_accepts() {
    for decoder in [
        "{type: CsvDecoder, delimiter: \";\"}",
        "{type: GzipDecoder, decoder: {type: JsonlDecoder}}",
        "{type: XmlDecoder}",
    ] {
        let dir = FixtureDir::new();
        let source = source_yaml("").replace(
            "      requester:",
            &format!("      decoder: {decoder}\n      requester:"),
        );
        let paths = inputs(
            &dir,
            "source.yaml",
            source.as_bytes(),
            CONNECTION.as_bytes(),
            DESTINATION.as_bytes(),
        );
        let output = run_cli(&paths);
        assert!(
            output.status.success(),
            "{decoder}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn validate_accepts_every_response_action_the_compiler_accepts() {
    for action in [
        "RATE_LIMITED",
        "IGNORE",
        "RETRY",
        "FAIL",
        "SUCCESS",
        "SPLIT_REQUEST_WINDOW",
    ] {
        let dir = FixtureDir::new();
        let mut source = source_yaml("").replace(
            "        authenticator:\n          type: NoAuth\n",
            &format!(
                "        authenticator:\n          type: NoAuth\n        error_handler:\n          type: DefaultErrorHandler\n          max_retries: 2\n          response_filters:\n            - type: HttpResponseFilter\n              action: {action}\n              http_codes: [429]\n"
            ),
        );
        if action == "SPLIT_REQUEST_WINDOW" {
            // The action needs a policy and a datetime cursor to compile.
            source = source
                .replace(
                    "      record_selector:",
                    "      request_window_splitting:\n        type: RequestWindowSplitting\n      record_selector:",
                )
                .replace(
                    "    schema_loader:",
                    "    incremental_sync:\n      type: DatetimeBasedCursor\n      cursor_field: date\n      datetime_format: \"%Y-%m-%d\"\n      start_datetime: \"2026-09-01\"\n      end_datetime: \"2026-09-04\"\n      step: P4D\n      cursor_granularity: P1D\n      start_time_option: {type: RequestOption, inject_into: request_parameter, field_name: start}\n      end_time_option: {type: RequestOption, inject_into: request_parameter, field_name: end}\n    schema_loader:",
                );
        }
        let paths = inputs(
            &dir,
            "source.yaml",
            source.as_bytes(),
            CONNECTION.as_bytes(),
            DESTINATION.as_bytes(),
        );
        let output = run_cli(&paths);
        assert!(
            output.status.success(),
            "{action}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn validate_applies_the_cdk_default_type_to_untyped_add_fields_entries() {
    let dir = FixtureDir::new();
    let source = source_yaml("").replace(
        "    schema_loader:",
        "    transformations:\n      - type: AddFields\n        fields:\n          - path: [copied]\n            value: \"{{ record['id'] }}\"\n    schema_loader:",
    );
    let paths = inputs(
        &dir,
        "source.yaml",
        source.as_bytes(),
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(feature = "http")]
#[test]
fn discover_checks_the_stream_selection_like_validate() {
    for (selection, code) in [
        (
            "  - name: nope\n    sync_mode: full_refresh\n",
            "RNL-STREAM-UNDECLARED",
        ),
        (
            "  - name: items\n    sync_mode: full_refresh\n  - name: items\n    sync_mode: full_refresh\n",
            "RNL-STREAM-DUPLICATE",
        ),
        (
            "  - name: items\n    sync_mode: incremental\n",
            "RNL-SYNC-MODE-INCOMPATIBLE",
        ),
    ] {
        let dir = FixtureDir::new();
        let source = dir.write("source.yaml", source_yaml("").as_bytes());
        let connection = dir.write(
            "connection.yaml",
            format!("id: local-test\nstreams:\n{selection}").as_bytes(),
        );
        let destination = dir.write("destination.yaml", DESTINATION.as_bytes());
        let output = command_with_triple("discover", &(source, connection, destination), &[])
            .output()
            .unwrap();
        let shown = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(output.status.code(), Some(2), "{code}: {shown}");
        assert!(shown.contains(code), "{code}: {shown}");
    }
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn a_compile_failure_names_the_stream_it_comes_from() {
    let dir = FixtureDir::new();
    // A datetime format outside the supported set passes the audit and is
    // refused by the compiler; the diagnostic must point at its stream.
    let source = source_yaml("").replace(
        "    schema_loader:",
        "    incremental_sync:\n      type: DatetimeBasedCursor\n      cursor_field: date\n      datetime_format: \"%A %B\"\n      start_datetime: \"2026-09-01\"\n    schema_loader:",
    );
    let paths = inputs(
        &dir,
        "source.yaml",
        source.as_bytes(),
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    let shown = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(output.status.code(), Some(2), "{shown}");
    assert!(
        shown.contains("/streams/0"),
        "the diagnostic must name the failing stream: {shown}"
    );
}

#[cfg(feature = "airbyte-import")]
#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn validate_warns_when_interval_seconds_is_shorter_than_deadline() {
    let dir = FixtureDir::new();
    let short_conn = format!(
        "{CONNECTION}\nschedule: \"* * * * *\"\ninterval_seconds: 30\nlimits:\n  deadline_seconds: 60\n"
    );
    let paths = inputs(
        &dir,
        "source.yaml",
        source_yaml("").as_bytes(),
        short_conn.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let text_out = command_with_triple("validate", &paths, &[])
        .output()
        .unwrap();
    assert!(
        text_out.status.success(),
        "{}",
        String::from_utf8_lossy(&text_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&text_out.stdout);
    assert!(
        stdout.contains("Warning: interval_seconds (30s) is shorter than the run deadline (60s)"),
        "expected interval warning in stdout: {stdout}"
    );

    let json_out = command_with_triple("validate", &paths, &["--json"])
        .output()
        .unwrap();
    assert!(json_out.status.success());
    let report: serde_json::Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(report["interval_warning"]["interval_seconds"], 30);
    assert_eq!(report["interval_warning"]["deadline_seconds"], 60);

    // No warning when interval_seconds >= deadline_seconds.
    let equal_conn = format!(
        "{CONNECTION}\nschedule: \"* * * * *\"\ninterval_seconds: 30\nlimits:\n  deadline_seconds: 30\n"
    );
    let equal_paths = inputs(
        &dir,
        "source.yaml",
        source_yaml("").as_bytes(),
        equal_conn.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let equal_json = command_with_triple("validate", &equal_paths, &["--json"])
        .output()
        .unwrap();
    assert!(equal_json.status.success());
    let equal_report: serde_json::Value = serde_json::from_slice(&equal_json.stdout).unwrap();
    assert!(equal_report.get("interval_warning").is_none());
}

// ---------------------------------------------------------------------------------------------
// Native manifests. Runnel runs `kind: manifest` documents only; the tests below write the
// manifest in that form and read the diagnostics a native manifest reports.
// ---------------------------------------------------------------------------------------------

/// A native manifest of one `items` stream with no authentication and no configuration.
#[cfg(feature = "http")]
fn native_source() -> Value {
    serde_json::json!({
        "api_version": "runnel/v1",
        "kind": "manifest",
        "id": "items-source",
        "version": "0.1.0",
        "base_url": "https://example.invalid/",
        "check": {"stream_names": ["items"]},
        "streams": [{
            "name": "items",
            "path": "items",
            "records_path": [],
            "schema": {"type": "object"}
        }]
    })
}

/// The native manifest with `config_schema` declaring `properties`; one that is `secret: true`
/// must also be mapped to a secret reference by the connection.
#[cfg(feature = "http")]
fn native_source_with_config(properties: Value) -> Value {
    let mut source = native_source();
    source["config_schema"] = serde_json::json!({
        "type": "object", "additionalProperties": false, "properties": properties
    });
    source
}

/// A connection that maps each of `keys` to a secret reference, with `config` as source values.
#[cfg(all(feature = "gcs", feature = "http"))]
fn native_connection(config: Value, keys: &[&str]) -> Vec<u8> {
    let references: serde_json::Map<String, Value> = keys
        .iter()
        .map(|key| {
            (
                (*key).to_owned(),
                format!("projects/canary-project/secrets/{key}/versions/1").into(),
            )
        })
        .collect();
    serde_json::to_vec(&serde_json::json!({
        "id": "local-test",
        "streams": [{"name": "items", "sync_mode": "full_refresh"}],
        "config": config,
        "secrets": references
    }))
    .unwrap()
}

/// Run `validate` on `source` and assert it succeeds or is rejected with `rejected`. Nothing the
/// manifest holds as `canary` reaches stdout or stderr, and the manifest bytes stay as written.
#[cfg(all(feature = "gcs", feature = "http"))]
fn assert_native_validation(
    source: &Value,
    connection: &[u8],
    rejected: Option<&str>,
    context: &str,
) {
    let dir = FixtureDir::new();
    let bytes = serde_json::to_vec(source).unwrap();
    let paths = inputs(
        &dir,
        "source.json",
        &bytes,
        connection,
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(
        output.status.success(),
        rejected.is_none(),
        "{context}: {stderr}"
    );
    if let Some(code) = rejected {
        assert!(
            parse_diagnostics(&output).iter().any(|d| d["code"] == code),
            "{context}: {code}: {stderr}"
        );
    }
    assert!(!stderr.contains("canary"), "{context}: {stderr}");
    assert!(
        !String::from_utf8_lossy(&output.stdout).contains("canary"),
        "{context}"
    );
    assert_eq!(fs::read(&paths.0).unwrap(), bytes, "{context}");
}

#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn reusable_defaulted_graph_and_spec_metadata_preserve_original_identity() {
    // The reusable part of a native manifest is a named schema that streams reference; the
    // `config_schema` declares a credential and describes a schema property as metadata.
    let dir = FixtureDir::new();
    let mut source = native_source_with_config(serde_json::json!({
        "resource": {"type": "string"},
        "api_key": {"type": "string", "secret": true}
    }));
    source["config_schema"]["required"] = serde_json::json!(["resource"]);
    source["schemas"] = serde_json::json!({"Item": {
        "type": "object",
        "properties": {"api_key": {"type": "string", "description": "metadata, not a credential value"}}
    }});
    source["streams"][0]["path"] = "{{ config['resource'] }}".into();
    source["streams"][0]["schema"] = serde_json::json!({"$ref": "#/schemas/Item"});
    let bytes = serde_json::to_vec(&source).unwrap();
    let connection = format!("{CONNECTION}config:\n  resource: items\n");
    let paths = inputs(
        &dir,
        "source.json",
        &bytes,
        connection.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["source_sha256"], sha256(&bytes));
    assert_eq!(fs::read(&paths.0).unwrap(), bytes);
    runnel_gcs::register_gcs().unwrap();
    let loaded = fixture_connection::load(&paths.0, &paths.1, &paths.2).unwrap();
    assert_eq!(loaded.source_bytes, bytes);
}

#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn validate_accepts_explicit_and_defaulted_json_decoder_at_retriever() {
    for decoder in [
        Some(serde_json::json!("json")),
        Some(serde_json::json!("default")),
        None,
    ] {
        let dir = FixtureDir::new();
        let mut source = native_source();
        if let Some(decoder) = decoder {
            source["streams"][0]["decoder"] = decoder;
        }
        let bytes = serde_json::to_vec(&source).unwrap();
        let paths = inputs(
            &dir,
            "source.json",
            &bytes,
            CONNECTION.as_bytes(),
            DESTINATION.as_bytes(),
        );
        let output = run_cli(&paths);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(fs::read(&paths.0).unwrap(), bytes);
    }
}

#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn request_map_type_key_and_inert_schema_refs_are_not_components() {
    let dir = FixtureDir::new();
    let mut source = native_source_with_config(serde_json::json!({"filter": {"type": "string"}}));
    source["description"] = "#/missing-description-is-inert".into();
    source["schemas"] = serde_json::json!({"item": {
        "type": "object", "$defs": {"item_id": {"type": "integer"}},
        "properties": {"id": {"$ref": "#/$defs/item_id"}}
    }});
    source["streams"][0]["schema"] = serde_json::json!({"$ref": "#/schemas/item"});
    source["streams"][0]["params"] =
        serde_json::json!({"type": "vehicle", "filter": "{{ config.filter }}"});
    let bytes = serde_json::to_vec(&source).unwrap();
    let connection = format!("{CONNECTION}config:\n  filter: active\n");
    let paths = inputs(
        &dir,
        "source.json",
        &bytes,
        connection.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["source_sha256"], sha256(&bytes));
    assert_eq!(fs::read(&paths.0).unwrap(), bytes);
}

#[cfg(feature = "http")]
#[test]
fn request_map_object_values_remain_unsupported_before_effects() {
    let dir = FixtureDir::new();
    let mut source = native_source();
    source["streams"][0]["params"] =
        serde_json::json!({"type": {"type": "CustomRequester", "class_name": "canary"}});
    let bytes = serde_json::to_vec(&source).unwrap();
    let paths = inputs(
        &dir,
        "source.json",
        &bytes,
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(!output.status.success());
    assert!(!String::from_utf8_lossy(&output.stderr).contains("canary"));
    assert_eq!(fs::read(&paths.0).unwrap(), bytes);
}

#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn optional_config_get_can_be_absent_when_a_safe_branch_handles_it() {
    let dir = FixtureDir::new();
    let mut source = native_source_with_config(serde_json::json!({
        "resource": {"type": "string"}, "override": {"type": "string"}
    }));
    source["streams"][0]["path"] =
        "{{ config['resource'] if config.get('override') else 'items' }}".into();
    let bytes = serde_json::to_vec(&source).unwrap();
    let connection = format!("{CONNECTION}config:\n  resource: unused\n");
    let paths = inputs(
        &dir,
        "source.json",
        &bytes,
        connection.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn cursor_pagination_validates_and_unsupported_cursor_expressions_fail_offline() {
    // The native cursor strategy reads the next cursor from an `expression`. With `inject_into:
    // path` the value is a complete next URL; otherwise it goes to the `param`.
    let paginator = |expression: &str, inject_into: &str| {
        let mut paginator = serde_json::json!({
            "type": "cursor",
            "expression": expression,
            "stop_condition": "{{ response.has_more is false }}",
            "page_size": "{{ config['page_size'] }}",
            "limit_param": "limit",
            "inject_into": inject_into
        });
        if inject_into != "path" {
            paginator["param"] = "X-Cursor".into();
        }
        paginator
    };
    for (expression, inject_into, accepted) in [
        (
            "{{ response.next if config.get('use_next') else none }}",
            "path",
            true,
        ),
        ("{{ headers.link.next.url }}", "path", true),
        ("{{ last_record['id'] }}", "header", true),
        ("{{ response.next | canary_filter }}", "header", false),
        ("{{ response.canary.items }}", "path", false),
        ("{{ stream_slice.canary }}", "header", false),
        // Text around the expression is one string, as the engine renders it.
        ("canary-{{ response.next }}", "path", true),
    ] {
        let dir = FixtureDir::new();
        let mut source = native_source_with_config(serde_json::json!({
            "page_size": {"type": "integer"}, "use_next": {"type": "string"}
        }));
        source["streams"][0]["pagination"] = paginator(expression, inject_into);
        let bytes = serde_json::to_vec(&source).unwrap();
        let connection = format!("{CONNECTION}config:\n  page_size: 50\n");
        let paths = inputs(
            &dir,
            "source.json",
            &bytes,
            connection.as_bytes(),
            DESTINATION.as_bytes(),
        );
        let output = run_cli(&paths);
        assert_eq!(
            output.status.success(),
            accepted,
            "{expression}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        if !accepted {
            assert!(
                parse_diagnostics(&output)
                    .iter()
                    .any(|d| unsupported_template_code(&d["code"])),
                "{expression}"
            );
            assert!(!String::from_utf8_lossy(&output.stderr).contains("canary"));
        }
        assert_eq!(fs::read(&paths.0).unwrap(), bytes);
    }
}

#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn token_authenticators_validate_and_rejected_forms_fail_offline() {
    use serde_json::json;
    let jwt = json!({"type":"jwt","secret_key":"{{ config['signing_key'] }}","algorithm":"RS256",
        "token_duration":600,"jwt_headers":{"kid":"{{ config['key_id'] }}"},"jwt_payload":{"iss":"canary-issuer"}});
    let session = json!({"type":"session_token",
        "login":{"base_url":"https://auth.example.invalid/","path":"login","method":"POST",
            "body":{"username":"{{ config['username'] }}","password":"{{ config['password'] }}"}},
        "session_token_path":["token"],"expiration_duration":"PT1H",
        "inject":{"header":"X-Session","token":"Token {{ session_token }}"}});
    // Unselected children need no credentials.
    let selective = json!({"type":"selective","selection_path":["credentials","auth_type"],
        "authenticators":{"jwt":jwt,"oauth":{"type":"oauth2_refresh_token",
            "token_url":"https://auth.example.invalid/token","client_id":"{{ config['client_id'] }}",
            "client_secret":"{{ config['client_secret'] }}","refresh_token":"{{ config['refresh_token'] }}"}}});
    let body_key =
        json!({"type":"api_key","token":"{{ config['api_key'] }}","body_json":"api_key"});
    // A literal signing key is a credential in clear: the schema refuses anything but a reference.
    let mut literal_key = jwt.clone();
    literal_key["secret_key"] = json!("canary-signing-key");
    let mut custom = selective.clone();
    custom["authenticators"]["custom"] =
        json!({"type":"custom","raw":{"type":"CustomAuthenticator","class_name":"canary.Custom"}});
    let secrets = [
        "signing_key",
        "username",
        "password",
        "session_token",
        "api_key",
    ];
    let config = json!({"key_id":"canary-kid","credentials":{"auth_type":"jwt"}});
    let mut unknown = config.clone();
    unknown["credentials"]["auth_type"] = json!("canary-basic");
    let mut picks_custom = config.clone();
    picks_custom["credentials"]["auth_type"] = json!("custom");
    let post = |body: Option<Value>| {
        let mut stream = json!({"method":"POST"});
        if let Some(body) = body {
            stream["body"] = body;
        }
        stream
    };
    for (auth, stream, config, rejected) in [
        (jwt.clone(), json!({}), config.clone(), None),
        (session, json!({}), config.clone(), None),
        (selective.clone(), json!({}), config.clone(), None),
        (
            body_key.clone(),
            post(Some(json!({"query":"canary"}))),
            config.clone(),
            None,
        ),
        (
            literal_key,
            json!({}),
            config.clone(),
            Some("RNL-MANIFEST-INVALID"),
        ),
        (
            selective.clone(),
            json!({}),
            json!({}),
            Some("RNL-AUTH-SELECTIVE-SELECTION-MISSING"),
        ),
        (
            selective,
            json!({}),
            unknown,
            Some("RNL-AUTH-SELECTIVE-SELECTION-UNKNOWN"),
        ),
        (
            custom,
            json!({}),
            picks_custom,
            Some("RNL-AUTH-SELECTIVE-CHILD-UNSUPPORTED"),
        ),
        (
            body_key.clone(),
            post(Some(json!({"api_key":"canary"}))),
            config.clone(),
            Some("RNL-AUTH-OPTION-COLLISION"),
        ),
        (
            body_key,
            json!({}),
            config,
            Some("RNL-AUTH-API-KEY-BODY-UNSUPPORTED"),
        ),
    ] {
        let mut source = native_source_with_config(json!({
            "key_id": {"type": "string"},
            "credentials": {"type": "object", "additionalProperties": false,
                "properties": {"auth_type": {"type": "string"}}},
            "signing_key": {"type": "string", "secret": true},
            "username": {"type": "string", "secret": true},
            "password": {"type": "string", "secret": true},
            "session_token": {"type": "string", "secret": true},
            "api_key": {"type": "string", "secret": true},
            "client_id": {"type": "string", "secret": true},
            "client_secret": {"type": "string", "secret": true},
            "refresh_token": {"type": "string", "secret": true}
        }));
        source["streams"][0]["path"] = json!("v1");
        source["streams"][0]["auth"] = auth.clone();
        for (key, value) in stream.as_object().unwrap() {
            source["streams"][0][key] = value.clone();
        }
        assert_native_validation(
            &source,
            &native_connection(config, &secrets),
            rejected,
            &auth.to_string(),
        );
    }
}

#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn rate_limit_backoff_and_api_budget_validate_and_rejected_forms_fail_offline() {
    use serde_json::json;
    let backoff = json!([
        {"from_header":{"header":"Retry-After","regex":"[0-9]+","max_wait_seconds":"{{ config['max_wait'] }}"}},
        {"until_header":{"header":"X-RateLimit-Reset","min_wait":2}},
        {"exponential":{"factor":1.5}}
    ]);
    let budget = json!({"remaining_header":"X-RateLimit-Remaining","rate_limit_statuses":[429],"policies":[
        {"type":"unlimited","matchers":[{"method":"POST"}]},
        {"type":"moving_window","rates":[{"limit":60,"window":"PT1M"}],
            "matchers":[{"url_base":"https://example.invalid","path_pattern":"^/v1/"}]},
        {"type":"fixed_window","window":"PT1H","max_requests":1000,"matchers":[]}]});
    let mut jitter = backoff.clone();
    jitter[2]["exponential"]["jitter_seconds"] = json!(1);
    let mut invalid_jitter = backoff.clone();
    invalid_jitter[2]["exponential"]["jitter_seconds"] = json!(1_000_001);
    let mut secret_header = backoff.clone();
    secret_header[0]["from_header"]["header"] = json!("{{ config['api_key'] }}");
    let mut bad_regex = backoff.clone();
    bad_regex[0]["from_header"]["regex"] = json!("(?=canary)");
    let mut bad_matcher = budget.clone();
    bad_matcher["policies"][1]["matchers"][0]["url_base"] = json!("https://example.invalid/canary");
    let mut bad_period = budget.clone();
    bad_period["policies"][2]["window"] = json!("P1M");
    for (strategies, api_budget, rejected) in [
        (backoff.clone(), Some(budget.clone()), None),
        (jitter, None, None),
        (
            json!([{"constant":{"delay_seconds":0.1,"jitter_seconds":0.2}}]),
            None,
            None,
        ),
        (invalid_jitter, None, Some("RNL-RETRY-BACKOFF-UNSUPPORTED")),
        (
            secret_header,
            None,
            Some("RNL-RETRY-BACKOFF-TEMPLATE-UNSUPPORTED"),
        ),
        (bad_regex, None, Some("RNL-RETRY-BACKOFF-REGEX-INVALID")),
        (
            backoff.clone(),
            Some(bad_matcher),
            Some("RNL-API-BUDGET-MATCHER-UNSUPPORTED"),
        ),
        (
            backoff,
            Some(bad_period),
            Some("RNL-API-BUDGET-POLICY-INVALID"),
        ),
    ] {
        let mut source = native_source_with_config(json!({
            "max_wait": {"type": "string"},
            "api_key": {"type": "string", "secret": true}
        }));
        source["streams"][0]["path"] = json!("v1");
        source["streams"][0]["retry"] = json!({
            "rules": [{"action": "retry", "http_codes": [429, 503]}],
            "backoff": strategies
        });
        if let Some(api_budget) = api_budget {
            source["api_budget"] = api_budget;
        }
        let connection = native_connection(json!({"max_wait": "600"}), &["api_key"]);
        assert_native_validation(&source, &connection, rejected, &format!("{rejected:?}"));
    }
}

#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn oauth_validates_and_rejected_forms_fail_offline() {
    use serde_json::json;
    let grant = json!({
        "type": "oauth2_refresh_token",
        "client_id": "{{ config['client_id'] }}",
        "client_secret": "{{ config['client_secret'] }}",
        "refresh_token": "{{ config['refresh_token'] }}",
        "token_url": "https://auth.example.invalid/token",
        "token_expiry_date_format": "%Y-%m-%dT%H:%M:%SZ"
    });
    let client_credentials = json!({
        "type": "oauth2_client_credentials",
        "client_id": "{{ config['client_id'] }}",
        "client_secret": "{{ config['client_secret'] }}",
        "token_url": "https://auth.example.invalid/token",
        "scopes": ["canary.read"],
        "refresh_request_body": {"audience": "canary-audience"}
    });
    // A token the connection supplies itself is a bearer token.
    let supplied = json!({"type": "bearer", "token": "{{ config['access_token'] }}"});
    let mut literal_secret = grant.clone();
    literal_secret["client_secret"] = json!("canary-client-secret");
    let mut query_endpoint = grant.clone();
    query_endpoint["token_url"] = json!("https://auth.example.invalid/token?canary=1");
    let all = [
        "client_id",
        "client_secret",
        "refresh_token",
        "access_token",
    ];
    for (auth, references, rejected) in [
        (grant.clone(), &all[..], None),
        (client_credentials, &all[..], None),
        (supplied, &all[..], None),
        (literal_secret, &all[..], Some("RNL-MANIFEST-INVALID")),
        (
            query_endpoint,
            &all[..],
            Some("RNL-AUTH-OAUTH-ENDPOINT-UNSAFE"),
        ),
        (
            grant,
            &["client_id", "refresh_token"][..],
            Some("RNL-SECRET-REFERENCE-REQUIRED"),
        ),
    ] {
        let mut source = native_source_with_config(json!({
            "client_id": {"type": "string", "secret": true},
            "client_secret": {"type": "string", "secret": true},
            "refresh_token": {"type": "string", "secret": true},
            "access_token": {"type": "string", "secret": true}
        }));
        source["streams"][0]["auth"] = auth.clone();
        assert_native_validation(
            &source,
            &native_connection(json!({}), references),
            rejected,
            &auth.to_string(),
        );
    }
}

#[test]
#[cfg(all(feature = "gcs", feature = "http"))]
fn unsupported_parameter_expressions_fail_before_execution_commands() {
    for command in ["validate", "dry-run", "check"] {
        let dir = FixtureDir::new();
        let mut source = native_source();
        source["streams"][0]["path"] = serde_json::json!("{{ unsafe_canary() }}");
        let bytes = serde_json::to_vec(&source).unwrap();
        let paths = inputs(
            &dir,
            "source.json",
            &bytes,
            CONNECTION.as_bytes(),
            DESTINATION.as_bytes(),
        );
        let output = command_with_triple(command, &paths, &["--json"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(!String::from_utf8_lossy(&output.stderr).contains("canary"));
        assert_eq!(fs::read(&paths.0).unwrap(), bytes);
    }
}

#[test]
#[cfg(all(feature = "gcs", feature = "http"))]
fn execution_commands_reject_a_selected_unsupported_stream_before_effects() {
    let unsupported = |source: &mut Value| {
        let mut other = source["streams"][0].clone();
        other["name"] = "other".into();
        other["path"] = "{{ SECRET_canary_function() }}".into();
        source["streams"].as_array_mut().unwrap().push(other);
    };
    for command in ["validate", "dry-run", "check"] {
        let dir = FixtureDir::new();
        let mut source = native_source();
        unsupported(&mut source);
        let bytes = serde_json::to_vec(&source).unwrap();
        // The stream with the unsupported template is left out of the manifest, so selecting it
        // is refused with its own code and nothing runs.
        let paths = inputs(
            &dir,
            "source.json",
            &bytes,
            b"id: local-test\nstreams:\n  - name: other\n    sync_mode: full_refresh\n",
            DESTINATION.as_bytes(),
        );
        let before = fs::read_dir(&dir.0).unwrap().count();
        let output = command_with_triple(command, &paths, &["--json"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let diagnostics = parse_diagnostics(&output);
        assert!(
            diagnostics
                .iter()
                .any(|d| d["code"] == "RNL-MANIFEST-STREAM-UNSUPPORTED"),
            "{diagnostics:?}"
        );
        assert!(!String::from_utf8_lossy(&output.stderr).contains("SECRET_canary"));
        assert!(output.stdout.is_empty());
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), before);
        assert_eq!(fs::read(&paths.0).unwrap(), bytes);
    }
    // The other stream of the same manifest still validates, and the report names the one left out.
    let dir = FixtureDir::new();
    let mut source = native_source();
    unsupported(&mut source);
    let paths = inputs(
        &dir,
        "source.json",
        &serde_json::to_vec(&source).unwrap(),
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["ignored_streams"]["count"], 1);
    assert_eq!(report["ignored_streams"]["streams"][0]["name"], "other");
    assert!(!String::from_utf8_lossy(&output.stdout).contains("SECRET_canary"));
}

#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn incremental_mode_requires_a_declared_cursor_and_destination_schema_must_be_valid() {
    let dir = FixtureDir::new();
    let source = serde_json::to_vec(&native_source()).unwrap();
    let incremental_connection =
        "id: local-test\nstreams:\n  - name: items\n    sync_mode: incremental\n";
    let no_cursor = inputs(
        &dir,
        "source.json",
        &source,
        incremental_connection.as_bytes(),
        DESTINATION.as_bytes(),
    );
    assert!(
        parse_diagnostics(&run_cli(&no_cursor))
            .iter()
            .any(|d| d["code"] == "RNL-SYNC-MODE-INCOMPATIBLE")
    );

    // A native manifest refuses an empty cursor block outright, at the field it lacks.
    let mut with_empty_cursor = native_source();
    with_empty_cursor["streams"][0]["incremental"] = serde_json::json!({});
    let empty_cursor = inputs(
        &dir,
        "empty-cursor.json",
        &serde_json::to_vec(&with_empty_cursor).unwrap(),
        incremental_connection.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let diagnostics = parse_diagnostics(&run_cli(&empty_cursor));
    assert!(
        diagnostics
            .iter()
            .any(|d| d["code"] == "RNL-MANIFEST-INVALID"
                && d["path"] == "/streams/0/incremental/cursor_field"),
        "{diagnostics:?}"
    );

    let invalid_destination = DESTINATION.replace("type: object", "type: not-a-json-schema-type");
    let bad_schema = inputs(
        &dir,
        "source.json",
        &source,
        CONNECTION.as_bytes(),
        invalid_destination.as_bytes(),
    );
    assert!(
        parse_diagnostics(&run_cli(&bad_schema))
            .iter()
            .any(|d| d["code"] == "RNL-DESTINATION-SCHEMA-INVALID")
    );

    let escaping_prefix = DESTINATION.replace("prefix: test/", "prefix: ../outside/");
    let bad_prefix = inputs(
        &dir,
        "source.json",
        &source,
        CONNECTION.as_bytes(),
        escaping_prefix.as_bytes(),
    );
    assert!(
        parse_diagnostics(&run_cli(&bad_prefix))
            .iter()
            .any(|d| d["code"] == "RNL-DESTINATION-PREFIX-INVALID")
    );
}

#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn api_key_manifest_requires_an_external_secret_reference_and_rejects_header_collision() {
    let dir = FixtureDir::new();
    let mut source = native_source_with_config(serde_json::json!({
        "api_key": {"type": "string", "secret": true}
    }));
    source["auth"] = serde_json::json!({
        "type": "api_key", "token": "{{ config.api_key }}", "header": "X-Api-Key"
    });
    let source_bytes = serde_json::to_vec(&source).unwrap();
    let no_reference = inputs(
        &dir,
        "source.json",
        &source_bytes,
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let diagnostics = parse_diagnostics(&run_cli(&no_reference));
    assert!(
        diagnostics
            .iter()
            .any(|d| d["code"] == "RNL-SECRET-REFERENCE-REQUIRED")
    );

    let with_reference = CONNECTION.replace(
        "streams:",
        "secrets:\n  api_key: projects/dev/secrets/api-key/versions/latest\nstreams:",
    );
    assert!(with_reference.contains("api_key: projects/dev/secrets/api-key/versions/latest"));
    assert_eq!(
        serde_saphyr::from_str::<Value>(&with_reference).unwrap()["secrets"]["api_key"],
        "projects/dev/secrets/api-key/versions/latest"
    );
    let mut collision = source.clone();
    collision["streams"][0]["headers"] = serde_json::json!({"x-api-key": "duplicate"});
    let collided = inputs(
        &dir,
        "source.json",
        &serde_json::to_vec(&collision).unwrap(),
        with_reference.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let collision_output = run_cli(&collided);
    assert!(
        parse_diagnostics(&collision_output)
            .iter()
            .any(|d| d["code"] == "RNL-AUTH-OPTION-COLLISION"),
        "{}",
        String::from_utf8_lossy(&collision_output.stderr)
    );

    let valid = inputs(
        &dir,
        "source.json",
        &source_bytes,
        with_reference.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&valid);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn json_rpc_post_requester_is_accepted_by_the_approved_manifest_subset() {
    let dir = FixtureDir::new();
    let mut source = native_source();
    source["streams"][0]["method"] = "POST".into();
    source["streams"][0]["body"] =
        serde_json::json!({"jsonrpc": "2.0", "method": "items", "params": {}, "id": 1});
    let paths = inputs(
        &dir,
        "source.json",
        &serde_json::to_vec(&source).unwrap(),
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[cfg(feature = "http")]
#[test]
fn embedded_secret_is_rejected_without_echoing_its_value() {
    let dir = FixtureDir::new();
    let mut source = native_source();
    source["auth"] = serde_json::json!({"type": "bearer", "token": "top-secret-canary"});
    let paths = inputs(
        &dir,
        "source.json",
        &serde_json::to_vec(&source).unwrap(),
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    let diagnostics = parse_diagnostics(&output);
    assert!(
        diagnostics
            .iter()
            .any(|item| item["code"] == "RNL-INLINE-SECRET"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!combined.contains("top-secret-canary"));
}

#[cfg(feature = "http")]
#[test]
fn malformed_and_unsupported_source_constructs_fail_closed() {
    let dir = FixtureDir::new();
    let malformed = inputs(
        &dir,
        "source.yaml",
        b"type: [broken",
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    assert!(
        parse_diagnostics(&run_cli(&malformed))
            .iter()
            .any(|d| d["code"] == "RNL-DOCUMENT-MALFORMED")
    );

    // A key the manifest schema does not declare is refused, whatever it stands for.
    let mut unsupported_source = native_source();
    unsupported_source["streams"][0]["custom_transformation"] = serde_json::json!({});
    let unsupported = inputs(
        &dir,
        "source.json",
        &serde_json::to_vec(&unsupported_source).unwrap(),
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    assert!(
        parse_diagnostics(&run_cli(&unsupported))
            .iter()
            .any(|d| d["code"] == "RNL-MANIFEST-INVALID")
    );

    let mut no_streams = native_source();
    no_streams["streams"] = serde_json::json!([]);
    let invalid_schema = inputs(
        &dir,
        "source.json",
        &serde_json::to_vec(&no_streams).unwrap(),
        CONNECTION.as_bytes(),
        DESTINATION.as_bytes(),
    );
    assert!(
        parse_diagnostics(&run_cli(&invalid_schema))
            .iter()
            .any(|d| d["code"] == "RNL-MANIFEST-INVALID")
    );
}

#[test]
fn source_describe_failures_emit_no_partial_stdout_and_name_safe_diagnostics() {
    // `source describe` reads one manifest and names why it cannot: a document that is not
    // readable, and one that is not a native manifest. A manifest without `config_schema` is no
    // failure: it asks for no value.
    for (id, bytes, code) in [
        ("malformed", &b"type: [broken"[..], "RNL-MANIFEST-INVALID"),
        (
            "wrong-version",
            &b"api_version: runnel/v2\nkind: manifest\nid: wrong-version\nversion: 0.1.0\nstreams: []\n"[..],
            "RNL-MANIFEST-INVALID",
        ),
    ] {
        let dir = FixtureDir::new();
        let bundle = bundle_with(&dir, id, bytes);
        let output = Command::new(env!("CARGO_BIN_EXE_runnel"))
            .args(["source", "describe", id, "--dir"])
            .arg(&bundle)
            .output()
            .unwrap();
        assert!(!output.status.success(), "{id}");
        assert!(output.stdout.is_empty(), "{id}");
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(code),
            "{id}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
}

#[cfg(all(feature = "gcs", feature = "http"))]
#[test]
fn validate_accepts_typed_request_bodies_and_an_incrementing_count_cursor() {
    for body in [
        serde_json::json!({"graphql": {"query": "{viewer{login}}"}}),
        serde_json::json!("hello"),
        serde_json::json!({"form": {"grant_type": "client_credentials"}}),
    ] {
        let dir = FixtureDir::new();
        let mut source = native_source();
        source["streams"][0]["method"] = "POST".into();
        source["streams"][0]["body"] = body.clone();
        let paths = inputs(
            &dir,
            "source.json",
            &serde_json::to_vec(&source).unwrap(),
            CONNECTION.as_bytes(),
            DESTINATION.as_bytes(),
        );
        let output = run_cli(&paths);
        assert!(
            output.status.success(),
            "{body}: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    let dir = FixtureDir::new();
    let mut source = native_source();
    source["streams"][0]["incremental"] =
        serde_json::json!({"type": "incrementing_count", "cursor_field": "id", "start": 0});
    let connection = "id: local-test\nstreams:\n  - name: items\n    sync_mode: incremental\n";
    let paths = inputs(
        &dir,
        "source.json",
        &serde_json::to_vec(&source).unwrap(),
        connection.as_bytes(),
        DESTINATION.as_bytes(),
    );
    let output = run_cli(&paths);
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}
