//! Shared, offline source/destination/entry-point contracts. Expectations here
//! are authored independently of the registry and production mode resolvers.
#![allow(dead_code, unused_imports)]
#![cfg(any(
    feature = "gcs",
    feature = "bigquery",
    feature = "duckdb",
    feature = "postgres-destination",
    feature = "mysql"
))]

use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs,
    path::PathBuf,
    process::{Command, Output},
    sync::atomic::{AtomicUsize, Ordering},
};

#[path = "support/project_args.rs"]
mod project_args;
static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "runnel-contracts-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }
    #[cfg(any(feature = "http", feature = "postgres"))]
    fn write(&self, name: &str, value: &Value) -> PathBuf {
        let path = self.0.join(name);
        fs::write(&path, serde_json::to_vec(&value.clone()).unwrap()).unwrap();
        path
    }
    fn destination(&self, kind: &str, mode: &str) -> Value {
        let schema = json!({"type":"object","required":["id"],"properties":{
            "id":{"type":"integer"},"updated_at":{"type":"string","format":"date-time"}
        }});
        match kind {
            "gcs" => json!({"type":kind,"bucket":"contract-test-bucket","format":"avro",
                "write_mode":mode,"schema":schema}),
            "bigquery" => json!({"type":kind,"project_id":"contract-test","dataset_id":"test",
                "location":"US","table_prefix":"contract","write_mode":mode,"schema":schema}),
            "duckdb" => json!({"type":kind,"path":self.0.join("never-opened.duckdb"),
                "write_mode":mode,"schema":schema}),
            "postgres" => {
                json!({"type":kind,"host":"localhost","database":"contract","username":"contract",
                "password_secret":"env:CONTRACT_TEST_PASSWORD","ssl_mode":"disable",
                "write_mode":mode,"schema":schema})
            }
            "mysql" => {
                json!({"type":kind,"host":"localhost","database":"contract","user":"contract",
                "password_secret":"env:CONTRACT_TEST_PASSWORD","allow_plain_loopback":false,
                "write_mode":mode,"schema":schema})
            }
            _ => panic!("unknown fixture adapter"),
        }
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn compiled_destinations() -> Vec<&'static str> {
    [
        cfg!(feature = "gcs").then_some("gcs"),
        cfg!(feature = "bigquery").then_some("bigquery"),
        cfg!(feature = "duckdb").then_some("duckdb"),
        cfg!(feature = "postgres-destination").then_some("postgres"),
        cfg!(feature = "mysql").then_some("mysql"),
    ]
    .into_iter()
    .flatten()
    .collect()
}

fn cli(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
        .output()
        .unwrap()
}

#[test]
fn compiled_native_specs_validate_independent_configuration_fixtures() {
    let fixture = Fixture::new();
    for kind in compiled_destinations() {
        let output = cli(&["destination", "describe", kind, "--json"]);
        assert!(output.status.success(), "{kind}: {:?}", output.stderr);
        let described: Value = serde_json::from_slice(&output.stdout).unwrap();
        let spec = described["specification"].clone();
        assert!(
            spec.is_object(),
            "{kind}: a compiled destination exposes a specification"
        );
        let validator = jsonschema::validator_for(&spec["connection_specification"]).unwrap();
        for mode in ["append", "overwrite", "append_deduped", "overwrite_deduped"] {
            let destination = fixture.destination(kind, mode);
            assert!(validator.is_valid(&destination), "{kind}/{mode}: {spec}");
        }
        let mut invalid = fixture.destination(kind, "append");
        invalid["write_mode"] = json!("invented_mode");
        assert!(
            !validator.is_valid(&invalid),
            "{kind}: unknown modes must fail"
        );
        invalid = fixture.destination(kind, "append");
        invalid["unexpected"] = json!(true);
        assert!(
            !validator.is_valid(&invalid),
            "{kind}: unknown fields must fail"
        );
    }
}

/// Five supported native pairs and the three unsupported mode pairs.
/// This intentionally does not calculate expectations using supports_pair().
#[test]
#[cfg(any(feature = "http", feature = "postgres"))]
fn native_validation_agrees_across_source_families_and_destination_mode_pairs() {
    let fixture = Fixture::new();
    let families = [
        cfg!(feature = "http").then_some("api"),
        cfg!(feature = "postgres").then_some("postgres"),
    ];
    for family in families.into_iter().flatten() {
        let source = if family == "api" {
            json!({"api_version":"runnel/v1","kind":"manifest","id":"contract-source",
                "version":"0.1.0","base_url":"https://example.invalid/",
                "check":{"stream_names":["items"]},
                "streams":[{"name":"items","path":"items","primary_key":["id"],
                    "records_path":["items"],
                    "incremental":{"cursor_field":"updated_at","format":"%Y-%m-%dT%H:%M:%SZ",
                        "start":"2026-01-01T00:00:00Z"},
                    "schema":{"type":"object","properties":{"id":{"type":"integer"},
                        "updated_at":{"type":"string","format":"date-time"}}}}]})
        } else {
            json!({"kind":"postgres","streams":[{"name":"items","schema":"public","table":"items",
                "primary_key":["id"],"cursor_field":"updated_at","json_schema":{"type":"object",
                "properties":{"id":{"type":"integer"},"updated_at":{"type":"string","format":"date-time"}}}}]})
        };
        fixture.write("source.json", &source);
        for kind in compiled_destinations() {
            fixture.write("project.json", &json!({"api_version":"runnel/v1",
                "source":{"id":"contract-source","type": if family == "api" {"api"} else {"postgres"},"manifest":"source.json"},
                "pipeline":"pipeline.json","destination":{"type":kind,"config":"destination.json"}}));
            for (source_mode, destination_mode, supported) in [
                ("full_refresh", "append", true),
                ("full_refresh", "overwrite", true),
                ("full_refresh", "overwrite_deduped", true),
                ("incremental", "append", true),
                ("incremental", "append_deduped", true),
                ("full_refresh", "append_deduped", false),
                ("incremental", "overwrite", false),
                ("incremental", "overwrite_deduped", false),
            ] {
                let mut pipeline = json!({"id":"contract-test",
                    "streams":[{"name":"items","sync_mode":source_mode}]});
                if family == "postgres" {
                    pipeline["config"] =
                        json!({"host":"example.invalid","database":"contract","username":"reader"});
                    pipeline["secrets"] =
                        json!({"password":"projects/test/secrets/test/versions/latest"});
                }
                fixture.write("pipeline.json", &pipeline);
                fixture.write(
                    "destination.json",
                    &fixture.destination(kind, destination_mode),
                );
                let output = project_args::command(&[
                    "validate",
                    "--json",
                    "--project",
                    fixture.0.join("project.json").to_str().unwrap(),
                ])
                .output()
                .unwrap();
                assert_eq!(
                    output.status.success(),
                    supported,
                    "{family}/{kind}/{source_mode}/{destination_mode}: {} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                if !supported {
                    let errors: Vec<Value> = serde_json::from_slice(&output.stderr).unwrap();
                    assert!(
                        errors
                            .iter()
                            .any(|error| error["code"] == "RNL-SYNC-DESTINATION-INCOMPATIBLE"),
                        "{family}/{kind}/{source_mode}/{destination_mode}: {errors:?}"
                    );
                }
                assert!(
                    !fixture.0.join("never-opened.duckdb").exists(),
                    "offline validation opened the destination"
                );
            }
        }
    }
}

#[test]
fn registry_specs_and_preflight_agree_with_the_declared_native_run() {
    use runnel_core::commit::{SourceSyncMode as Source, WriteMode as Mode};
    use runnel_core::destinations::{self, DestinationOperation as Operation};
    register_destinations().unwrap();

    let fixture = Fixture::new();
    let pairs = [
        (Source::FullRefresh, Mode::Append, "append", true),
        (Source::FullRefresh, Mode::Overwrite, "overwrite", true),
        (
            Source::FullRefresh,
            Mode::OverwriteDeduped,
            "overwrite_deduped",
            true,
        ),
        (Source::Incremental, Mode::Append, "append", true),
        (
            Source::Incremental,
            Mode::AppendDeduped,
            "append_deduped",
            true,
        ),
        (
            Source::FullRefresh,
            Mode::AppendDeduped,
            "append_deduped",
            false,
        ),
        (Source::Incremental, Mode::Overwrite, "overwrite", false),
        (
            Source::Incremental,
            Mode::OverwriteDeduped,
            "overwrite_deduped",
            false,
        ),
    ];
    let matrix = destinations::support_matrix();
    for kind in compiled_destinations() {
        let spec = destinations::specification(kind).unwrap();
        assert_eq!(spec["operation_capabilities"], matrix[kind]);
        assert!(matrix[kind]["protocol_write"].is_null());
        for (operation, key) in [(Operation::NativeRun, "native_run")] {
            let declared = destinations::capabilities(kind, operation);
            let declared = declared.expect("compiled operation");
            assert_eq!(serde_json::to_value(declared).unwrap(), matrix[kind][key]);
            for (source, mode, text, native_supported) in pairs {
                let supported = native_supported;
                assert_eq!(
                    declared.supports_pair(source, mode),
                    supported,
                    "{kind}/{key}/{source:?}/{mode:?}"
                );
                let config = fixture.destination(kind, text);
                let preflight =
                    destinations::preflight_operation(kind, operation, &config, &[source]);
                assert_eq!(
                    preflight.is_ok(),
                    supported,
                    "{kind}/{key}/{source:?}/{mode:?}: {preflight:?}"
                );
            }
            assert_eq!(
                matrix[kind][key]["checkpoint"],
                match kind {
                    "bigquery" | "postgres" | "mysql" => "with_run",
                    _ => "independent",
                }
            );
            // Every destination but devnull, which discards its rows, writes the `_runnel_*`
            // control columns.
            assert_eq!(
                matrix[kind][key]["control_columns"],
                json!(kind != "devnull"),
                "{kind}/{key}"
            );
        }
    }
}

/// The write modes are a property of the destination type, not of the format it writes. Every
/// output format of an object destination, JSON Lines included, accepts the same four modes, the same
/// source and mode pairs and refuses the same three, and an absent or unknown mode is refused for
/// every format alike. The expectations are written here, not calculated by the production resolvers.
#[test]
#[cfg(feature = "gcs")]
fn every_output_format_of_an_object_destination_has_the_same_write_mode_contract() {
    use runnel_core::commit::{SourceSyncMode as Source, WriteMode as Mode};
    use runnel_core::destinations::{self, DestinationOperation as Operation};
    register_destinations().unwrap();

    let fixture = Fixture::new();
    let spec = destinations::specification("gcs").unwrap();
    let validator = jsonschema::validator_for(&spec["connection_specification"]).unwrap();
    let pairs = [
        (Source::FullRefresh, Mode::Append, "append", true),
        (Source::FullRefresh, Mode::Overwrite, "overwrite", true),
        (
            Source::FullRefresh,
            Mode::OverwriteDeduped,
            "overwrite_deduped",
            true,
        ),
        (Source::Incremental, Mode::Append, "append", true),
        (
            Source::Incremental,
            Mode::AppendDeduped,
            "append_deduped",
            true,
        ),
        (
            Source::FullRefresh,
            Mode::AppendDeduped,
            "append_deduped",
            false,
        ),
        (Source::Incremental, Mode::Overwrite, "overwrite", false),
        (
            Source::Incremental,
            Mode::OverwriteDeduped,
            "overwrite_deduped",
            false,
        ),
    ];
    for format in ["avro", "parquet", "csv", "orc", "jsonl"] {
        for mode in ["append", "overwrite", "append_deduped", "overwrite_deduped"] {
            let mut destination = fixture.destination("gcs", mode);
            destination["format"] = json!(format);
            assert!(validator.is_valid(&destination), "{format}/{mode}: {spec}");
        }
        let mut invalid = fixture.destination("gcs", "append");
        invalid["format"] = json!(format);
        invalid["write_mode"] = json!("invented_mode");
        assert!(
            !validator.is_valid(&invalid),
            "{format}: unknown modes must fail"
        );
        for (source, mode, text, supported) in pairs {
            let mut config = fixture.destination("gcs", text);
            config["format"] = json!(format);
            let preflight =
                destinations::preflight_operation("gcs", Operation::NativeRun, &config, &[source]);
            assert_eq!(
                preflight.is_ok(),
                supported,
                "{format}/{source:?}/{mode:?}: {preflight:?}"
            );
        }
    }
    let mut unknown = fixture.destination("gcs", "append");
    unknown["format"] = json!("json");
    assert!(
        !validator.is_valid(&unknown),
        "a format outside the contract is refused"
    );
}

/// Every directory of `destinations/` names a destination type some documented build writes to:
/// `runnel destination describe` reports it available when its feature is compiled. A type the release
/// reports as unavailable has no writer in any build, so it is checked separately below. A
/// descriptor with no writer behind it fails here.
#[test]
fn every_shipped_destination_directory_names_a_type_with_a_writer() {
    // (directory and destination type, whether this build compiles its feature)
    let writers = [
        ("azure_blob", cfg!(feature = "azure")),
        ("bigquery", cfg!(feature = "bigquery")),
        ("clickhouse", cfg!(feature = "clickhouse")),
        ("databricks", cfg!(feature = "databricks")),
        ("devnull", true),
        ("duckdb", cfg!(feature = "duckdb")),
        ("gcs", cfg!(feature = "gcs")),
        ("kafka", cfg!(feature = "kafka")),
        ("local", cfg!(feature = "localfs")),
        ("mssql", cfg!(feature = "mssql")),
        ("mysql", cfg!(feature = "mysql")),
        ("postgres", cfg!(feature = "postgres-destination")),
        ("pubsub", cfg!(feature = "pubsub")),
        ("redshift", cfg!(feature = "redshift")),
        ("s3", cfg!(feature = "s3")),
        ("sheets", cfg!(feature = "sheets")),
        ("snowflake", cfg!(feature = "snowflake")),
    ];
    const UNAVAILABLE: [&str; 0] = [];
    let root = destinations_root();
    let shipped = shipped_destination_types();
    let mut expected: Vec<&str> = writers
        .iter()
        .map(|(kind, _)| *kind)
        .chain(UNAVAILABLE)
        .collect();
    expected.sort_unstable();
    assert_eq!(
        shipped, expected,
        "a directory of destinations/ has no writer, or a writer has no directory"
    );
    for (kind, compiled) in writers {
        let descriptor = std::fs::read_to_string(root.join(kind).join("manifest.yaml")).unwrap();
        assert!(descriptor.contains(&format!("\nid: {kind}\n")), "{kind}");
        if compiled {
            let output = cli(&["destination", "describe", kind, "--json"]);
            assert!(
                output.status.success(),
                "{kind}: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let described: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert_eq!(described["available"], true, "{kind}: {described}");
        }
    }
    for kind in UNAVAILABLE {
        let descriptor = std::fs::read_to_string(root.join(kind).join("manifest.yaml")).unwrap();
        let message = format!("Destination type {kind} is not available in this release.");
        assert!(descriptor.contains(&format!("\nid: {kind}\n")), "{kind}");
        assert!(descriptor.contains("\nstatus: unavailable\n"), "{kind}");
        assert!(
            descriptor.contains(&format!("\nmessage: {message}\n")),
            "{kind}"
        );
        let output = cli(&["destination", "describe", kind, "--json"]);
        assert!(output.status.success(), "{kind}: describe still answers");
        let described: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            described["available"], false,
            "{kind}: an unavailable type is reported as such"
        );
    }
}

/// The `destinations/` directory of the repository.
fn destinations_root() -> PathBuf {
    std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../destinations")
}

/// The destination types shipped as directories of `destinations/`, sorted.
fn shipped_destination_types() -> Vec<String> {
    let mut shipped: Vec<String> = fs::read_dir(destinations_root())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        // Git tracks no empty directory: one left behind locally is not shipped.
        .filter(|path| path.is_dir() && fs::read_dir(path).unwrap().next().is_some())
        .map(|path| path.file_name().unwrap().to_str().unwrap().to_owned())
        .collect();
    shipped.sort();
    shipped
}

/// The destination types the binary registers: the literal name that each `register_runtime`,
/// `register_not_compiled` and `register_unavailable` call passes first. A call that passes its type
/// as a constant has no literal, so its other build branch must name the type too.
fn registered_destination_types(main_source: &str) -> BTreeSet<String> {
    let mut types = BTreeSet::new();
    let calls = [
        "register_runtime(",
        "register_not_compiled(",
        "register_unavailable(",
        // The shared helper that registers a destination type this build leaves out.
        "register_uncompiled_destination(",
    ];
    for call in calls {
        for (at, _) in main_source.match_indices(call) {
            let rest = main_source[at + call.len()..].trim_start();
            if let Some(literal) = rest.strip_prefix('"') {
                types.insert(literal.split('"').next().unwrap_or_default().to_owned());
            }
        }
    }
    types
}

/// Every destination type the binary registers has a descriptor under `destinations/`, and every
/// descriptor names a registered type. The registrations are read from `register_destinations` in
/// common/destinations/src/lib.rs, the one place where every binary builds its registry.
#[test]
fn every_registered_destination_type_has_a_descriptor_and_every_descriptor_names_one() {
    let main = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../common/destinations/src/lib.rs");
    let main_source = fs::read_to_string(main).unwrap();
    let registered = registered_destination_types(&main_source);
    let shipped: BTreeSet<String> = shipped_destination_types().into_iter().collect();
    assert_eq!(
        shipped, registered,
        "destinations/ and the registration in common/destinations/src/lib.rs name different types"
    );
}

// The same signature as the binary's `register_destinations`, so the shared support module
// (`tests/unit/tests.rs`) compiles against either one.
fn register_destinations() -> Result<(), &'static str> {
    #[cfg(feature = "gcs")]
    runnel_gcs::register_gcs().unwrap();
    #[cfg(feature = "bigquery")]
    runnel_bigquery::bigquery_control::register().unwrap();
    #[cfg(feature = "duckdb")]
    runnel_duckdb::register().unwrap();
    #[cfg(feature = "postgres-destination")]
    runnel_postgres::destination::register_destination().unwrap();
    #[cfg(feature = "mysql")]
    runnel_mysql::register().unwrap();
    Ok(())
}

#[test]
fn operation_specification_preserves_a_valid_open_adapter_schema() {
    use runnel_core::destinations::{
        self, DestinationContract, DestinationOperation, LoadedDestination, StreamSelection,
    };
    use std::sync::Arc;
    struct OpenContract;
    impl DestinationContract for OpenContract {
        fn capabilities(
            &self,
            operation: DestinationOperation,
        ) -> Option<destinations::OperationCapabilities> {
            Some(destinations::object_capabilities(operation))
        }
        fn specification(&self) -> Option<Value> {
            Some(json!({"connection_specification":{"type":"object"}}))
        }
        fn allowed_fields(&self) -> &'static [&'static str] {
            &["type", "write_mode"]
        }
        fn validate(&self, _: &Value, _: &[StreamSelection]) -> Vec<runnel_core::Diagnostic> {
            panic!("SPEC must not load an adapter")
        }
        fn load(&self, _: &Value) -> Result<Arc<dyn LoadedDestination>, runnel_core::Diagnostic> {
            panic!("SPEC must not load an adapter")
        }
    }
    destinations::register(destinations::DestinationRegistration {
        destination_type: "r5-open-spec",
        contract: Arc::new(OpenContract),
        flags: Default::default(),
        terminal_records: None,
    })
    .unwrap();
    let spec =
        destinations::specification_for_operation("r5-open-spec", DestinationOperation::NativeRun)
            .unwrap();
    assert!(
        jsonschema::validator_for(&spec["connection_specification"]).is_ok(),
        "{spec}"
    );
}
