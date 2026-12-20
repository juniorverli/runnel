//! Shared, offline source/destination/entry-point contracts. Expectations here
//! are authored independently of the registry and production mode resolvers.
//!
//! The file is data-driven over every destination type: the table lists the seventeen types of
//! `destinations/` once (`types()`), with what `docs/reference/delivery-guarantees.md` says each one accepts (the
//! pairs of sync mode and write mode, the code that refuses the rest, how it checkpoints). Each test
//! below runs over the types this build compiles, so a feature that joins a build joins every test,
//! and a test that names a type nobody listed fails (`the_table_names_every_destination_of_the_catalog`).
//! The formats of an object store come from the `formats` of its manifest, so a format added there is
//! run by the specification test without an edit here.
#![allow(dead_code, unused_imports)]

use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    fs,
    path::PathBuf,
    process::{Command, Output},
    sync::{
        OnceLock,
        atomic::{AtomicUsize, Ordering},
    },
};

#[path = "support/project_args.rs"]
mod project_args;
static NEXT: AtomicUsize = AtomicUsize::new(0);

/// A pair of sync mode and write mode, as the documents spell them.
type Pair = (&'static str, &'static str);

const FR_APPEND: Pair = ("full_refresh", "append");
const FR_OVERWRITE: Pair = ("full_refresh", "overwrite");
const FR_OVERWRITE_DEDUPED: Pair = ("full_refresh", "overwrite_deduped");
const INC_APPEND: Pair = ("incremental", "append");
const INC_APPEND_DEDUPED: Pair = ("incremental", "append_deduped");

/// The five pairs every type that lists the four write modes accepts.
const STANDARD: &[Pair] = &[
    FR_APPEND,
    FR_OVERWRITE,
    FR_OVERWRITE_DEDUPED,
    INC_APPEND,
    INC_APPEND_DEDUPED,
];

/// Every pair of a sync mode and a write mode: the five above and the three nobody accepts.
const EVERY_PAIR: [Pair; 8] = [
    FR_APPEND,
    FR_OVERWRITE,
    FR_OVERWRITE_DEDUPED,
    INC_APPEND,
    INC_APPEND_DEDUPED,
    ("full_refresh", "append_deduped"),
    ("incremental", "overwrite"),
    ("incremental", "overwrite_deduped"),
];

const WRITE_MODES: [&str; 4] = ["append", "overwrite", "append_deduped", "overwrite_deduped"];

const SYNC_INCOMPATIBLE: &str = "RNL-SYNC-DESTINATION-INCOMPATIBLE";

/// The types whose published connection specification does not close the document
/// (`additionalProperties: false`) although the native validation refuses a field the adapter does
/// not list (`allowed_fields`). Each is a divergence the owner decides: close the specification, or
/// keep it open on purpose. The reason says what the code has today.
const OPEN_SPECIFICATIONS: &[(&str, &str)] = &[(
    "databricks",
    "`Contract::specification` in `adapters/databricks/src/control.rs` lists the seventeen fields of `FIELDS` as properties and has no `additionalProperties`; the manifest `destinations/databricks/manifest.yaml` has `additionalProperties: false`",
)];

/// What the documentation says about one destination type. Written by hand from the matrix of
/// `docs/reference/delivery-guarantees.md` and the destination pages; nothing here is computed
/// from the registry.
struct Type {
    id: &'static str,
    /// Whether this build compiles the writer.
    compiled: bool,
    /// The pairs `runnel validate` accepts.
    pairs: &'static [Pair],
    /// The code of the type's own refusal of a write mode it does not list, `""` when it lists all
    /// four. Pinned by the table of `docs/reference/delivery-guarantees.md` ("Write modes: one contract").
    refuses_absent_mode_with: &'static str,
    /// `checkpoint` of `operation_capabilities`.
    checkpoint: &'static str,
    /// Whether the rows it writes carry the control columns.
    control_columns: bool,
    /// Whether the adapter publishes a connection specification (`runnel destination describe`).
    specification: bool,
    /// Whether an incremental stream needs a `control` location in the document.
    needs_control_for_incremental: bool,
}

impl Type {
    /// Whether some pair of the type has this write mode.
    fn lists(&self, mode: &str) -> bool {
        self.pairs.iter().any(|(_, listed)| *listed == mode)
    }

    fn accepts(&self, pair: Pair) -> bool {
        self.pairs.contains(&pair)
    }

    /// The code a refusal of `pair` has when the type's own check runs: the type's own code for a
    /// mode it does not list, the pair code for a listed mode in a pair it does not accept.
    fn refusal_code(&self, pair: Pair) -> &'static str {
        if self.lists(pair.1) {
            SYNC_INCOMPATIBLE
        } else {
            self.refuses_absent_mode_with
        }
    }
}

/// The seventeen destination types of `destinations/`, sorted by id.
fn types() -> [Type; 17] {
    [
        Type {
            id: "azure_blob",
            compiled: cfg!(feature = "azure"),
            pairs: STANDARD,
            refuses_absent_mode_with: "",
            checkpoint: "independent",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: false,
        },
        Type {
            id: "bigquery",
            compiled: cfg!(feature = "bigquery"),
            pairs: STANDARD,
            refuses_absent_mode_with: "",
            checkpoint: "with_run",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: false,
        },
        Type {
            id: "clickhouse",
            compiled: cfg!(feature = "clickhouse"),
            pairs: &[FR_APPEND, FR_OVERWRITE, FR_OVERWRITE_DEDUPED, INC_APPEND],
            refuses_absent_mode_with: "RNL-CLICKHOUSE-DESTINATION-INVALID",
            checkpoint: "unsupported",
            control_columns: true,
            specification: false,
            needs_control_for_incremental: false,
        },
        Type {
            id: "databricks",
            compiled: cfg!(feature = "databricks"),
            pairs: STANDARD,
            refuses_absent_mode_with: "",
            checkpoint: "unsupported",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: false,
        },
        Type {
            id: "devnull",
            compiled: true,
            pairs: &[FR_APPEND, FR_OVERWRITE, FR_OVERWRITE_DEDUPED],
            refuses_absent_mode_with: SYNC_INCOMPATIBLE,
            checkpoint: "unsupported",
            // It discards its rows, so none carries the control columns.
            control_columns: false,
            specification: true,
            needs_control_for_incremental: false,
        },
        Type {
            id: "duckdb",
            compiled: cfg!(feature = "duckdb"),
            pairs: STANDARD,
            refuses_absent_mode_with: "",
            checkpoint: "independent",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: false,
        },
        Type {
            id: "gcs",
            compiled: cfg!(feature = "gcs"),
            pairs: STANDARD,
            refuses_absent_mode_with: "",
            checkpoint: "independent",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: false,
        },
        Type {
            id: "kafka",
            compiled: cfg!(feature = "kafka"),
            pairs: &[FR_APPEND, INC_APPEND],
            refuses_absent_mode_with: "RNL-KAFKA-DESTINATION-INVALID",
            checkpoint: "with_run",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: true,
        },
        Type {
            id: "local",
            compiled: cfg!(feature = "localfs"),
            pairs: STANDARD,
            refuses_absent_mode_with: "",
            checkpoint: "independent",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: false,
        },
        Type {
            id: "mssql",
            compiled: cfg!(feature = "mssql"),
            pairs: STANDARD,
            refuses_absent_mode_with: "",
            checkpoint: "with_run",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: false,
        },
        Type {
            id: "mysql",
            compiled: cfg!(feature = "mysql"),
            pairs: STANDARD,
            refuses_absent_mode_with: "",
            checkpoint: "with_run",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: false,
        },
        Type {
            id: "postgres",
            compiled: cfg!(feature = "postgres-destination"),
            pairs: STANDARD,
            refuses_absent_mode_with: "",
            checkpoint: "with_run",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: false,
        },
        Type {
            id: "pubsub",
            compiled: cfg!(feature = "pubsub"),
            pairs: &[FR_APPEND, INC_APPEND],
            refuses_absent_mode_with: "RNL-PUBSUB-DESTINATION-INVALID",
            checkpoint: "with_run",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: true,
        },
        Type {
            id: "redshift",
            compiled: cfg!(feature = "redshift"),
            pairs: &[FR_APPEND, FR_OVERWRITE, INC_APPEND],
            refuses_absent_mode_with: "RNL-REDSHIFT-CONFIG",
            checkpoint: "with_run",
            control_columns: true,
            specification: false,
            needs_control_for_incremental: false,
        },
        Type {
            id: "s3",
            compiled: cfg!(feature = "s3"),
            pairs: STANDARD,
            refuses_absent_mode_with: "",
            checkpoint: "independent",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: false,
        },
        Type {
            id: "sheets",
            compiled: cfg!(feature = "sheets"),
            pairs: &[FR_APPEND, FR_OVERWRITE, INC_APPEND],
            refuses_absent_mode_with: "RNL-SHEETS-DESTINATION-INVALID",
            checkpoint: "with_run",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: true,
        },
        Type {
            id: "snowflake",
            compiled: cfg!(feature = "snowflake"),
            pairs: &[FR_APPEND, FR_OVERWRITE, INC_APPEND],
            refuses_absent_mode_with: "RNL-SNOWFLAKE-CONFIG",
            checkpoint: "with_run",
            control_columns: true,
            specification: true,
            needs_control_for_incremental: false,
        },
    ]
}

/// The types this build compiles.
fn compiled_types() -> Vec<Type> {
    types().into_iter().filter(|kind| kind.compiled).collect()
}

/// Registers every adapter this build compiles in, once, the way the binary does.
fn register_destinations() -> Result<(), &'static str> {
    static REGISTERED: OnceLock<Result<(), &'static str>> = OnceLock::new();
    *REGISTERED.get_or_init(runnel_destinations::register)
}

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

    /// A control location the build can open, for the types that keep an incremental cursor there.
    fn control_location(&self) -> Option<Value> {
        if cfg!(feature = "localfs") {
            Some(json!({"type":"local","path":self.0.join("control")}))
        } else if cfg!(feature = "gcs") {
            Some(json!({"type":"gcs","bucket":"contract-test-control"}))
        } else {
            None
        }
    }

    /// A document of the type `kind` that is valid in every field, with the write mode `mode`
    /// and, for a type whose incremental streams need one, a control location.
    fn destination(&self, kind: &str, mode: &str) -> Value {
        let mut document = self.document(kind, mode);
        if types()
            .iter()
            .any(|entry| entry.id == kind && entry.needs_control_for_incremental)
            && let Some(control) = self.control_location()
        {
            document["control"] = control;
        }
        document
    }

    fn document(&self, kind: &str, mode: &str) -> Value {
        let schema = json!({"type":"object","required":["id"],"properties":{
            "id":{"type":"integer"},"updated_at":{"type":"string","format":"date-time"}
        }});
        match kind {
            "azure_blob" => {
                json!({"type":kind,"container":"contract-test","account":"contractacct",
                "auth":"shared_key","secret":"env:CONTRACT_TEST_SECRET","format":"avro",
                "write_mode":mode,"schema":schema})
            }
            "bigquery" => json!({"type":kind,"project_id":"contract-test","dataset_id":"test",
                "location":"US","table_prefix":"contract","write_mode":mode,"schema":schema}),
            "clickhouse" => json!({"type":kind,"url":"https://clickhouse.example:8443",
                "database":"contract","table_prefix":"contract",
                "user_secret":"env:CONTRACT_TEST_USER","password_secret":"env:CONTRACT_TEST_PASSWORD",
                "write_mode":mode,"schema":schema}),
            "databricks" => json!({"type":kind,"host":"https://workspace.example.test",
                "warehouse_id":"warehouse-1","catalog":"main","target_schema":"contract",
                "staging_bucket":"staging-bucket","staging_prefix":"contract/staging",
                "pat_secret":"env:CONTRACT_TEST_SECRET","write_mode":mode,"schema":schema}),
            "devnull" => json!({"type":kind,"write_mode":mode,"schema":schema}),
            "duckdb" => json!({"type":kind,"path":self.0.join("never-opened.duckdb"),
                "write_mode":mode,"schema":schema}),
            "gcs" => json!({"type":kind,"bucket":"contract-test-bucket","format":"avro",
                "write_mode":mode,"schema":schema}),
            "kafka" => json!({"type":kind,"bootstrap_servers":["localhost:9092"],"topic":"items",
                "write_mode":mode,"schema":schema}),
            "local" => json!({"type":kind,"path":self.0.join("store"),"format":"avro",
                "write_mode":mode,"schema":schema}),
            "mssql" => json!({"type":kind,"host":"localhost","database":"contract",
                "username":"contract","password_secret":"env:CONTRACT_TEST_PASSWORD",
                "ssl_mode":"disable","write_mode":mode,"schema":schema}),
            "mysql" => {
                json!({"type":kind,"host":"localhost","database":"contract","user":"contract",
                "password_secret":"env:CONTRACT_TEST_PASSWORD","allow_plain_loopback":false,
                "write_mode":mode,"schema":schema})
            }
            "postgres" => {
                json!({"type":kind,"host":"localhost","database":"contract","username":"contract",
                "password_secret":"env:CONTRACT_TEST_PASSWORD","ssl_mode":"disable",
                "write_mode":mode,"schema":schema})
            }
            "pubsub" => json!({"type":kind,"project":"project-1","topic":"items",
                "write_mode":mode,"schema":schema}),
            "redshift" => json!({"type":kind,"region":"us-east-1","database":"dev",
                "target_schema":"analytics","workgroup_name":"workgroup","s3_bucket":"bucket",
                "iam_role_arn":"arn:aws:iam::123456789012:role/ContractRead",
                "write_mode":mode,"schema":schema}),
            "s3" => json!({"type":kind,"bucket":"contract-test-bucket","format":"avro",
                "write_mode":mode,"schema":schema}),
            "sheets" => json!({"type":kind,"spreadsheet_id":"sheet-1",
                "write_mode":mode,"schema":schema}),
            "snowflake" => json!({"type":kind,"account":"contract-account","database":"ANALYTICS",
                "oauth_token_secret":"env:CONTRACT_TEST_SECRET","write_mode":mode,"schema":schema}),
            _ => panic!("unknown fixture adapter `{kind}`: add it to `Fixture::document`"),
        }
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn cli(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_runnel"))
        .args(args)
        .env_remove("RUNNEL_CONTROL_BUCKET")
        .env_remove("RUNNEL_PIPELINE_CONFIG_SHA256")
        .output()
        .unwrap()
}

/// The table lists exactly the destination types of the catalog, and its write modes and the
/// manifest's agree: a type added to `destinations/` and not here fails this test, and so does a
/// type whose manifest lists a mode the table does not know.
#[test]
fn the_table_names_every_destination_of_the_catalog() {
    use runnel_core::destinations::{catalog_entry, catalog_ids};
    let listed: Vec<&str> = types().iter().map(|kind| kind.id).collect();
    assert_eq!(
        listed,
        catalog_ids(),
        "the types of this table and the catalog of destinations/ differ"
    );
    for kind in types() {
        let manifest = catalog_entry(kind.id).unwrap().manifest;
        let declared: BTreeSet<&str> = manifest["write_modes"]
            .as_array()
            .unwrap_or_else(|| panic!("{}: the manifest lists no write_modes", kind.id))
            .iter()
            .map(|mode| mode.as_str().unwrap())
            .collect();
        let documented: BTreeSet<&str> = WRITE_MODES
            .into_iter()
            .filter(|mode| kind.lists(mode))
            .collect();
        assert_eq!(
            declared, documented,
            "{}: write modes of the manifest and of the table",
            kind.id
        );
        assert_eq!(
            kind.refuses_absent_mode_with.is_empty(),
            documented.len() == WRITE_MODES.len(),
            "{}: a type lists every mode or has the code that refuses the others",
            kind.id
        );
    }
}

#[test]
fn compiled_native_specs_validate_independent_configuration_fixtures() {
    let fixture = Fixture::new();
    for kind in compiled_types() {
        let id = kind.id;
        let output = cli(&["destination", "describe", id, "--json"]);
        assert!(output.status.success(), "{id}: {:?}", output.stderr);
        let described: Value = serde_json::from_slice(&output.stdout).unwrap();
        let spec = described["specification"].clone();
        if !kind.specification {
            // The adapter publishes no connection specification: its manifest is the only schema.
            continue;
        }
        assert!(
            spec.is_object(),
            "{id}: a compiled destination exposes a specification"
        );
        assert!(
            spec["connection_specification"]["properties"]["write_mode"].is_object(),
            "{id}: the specification has no write_mode property: {spec}"
        );
        let validator = jsonschema::validator_for(&spec["connection_specification"]).unwrap();
        for mode in WRITE_MODES {
            let destination = fixture.destination(id, mode);
            assert_eq!(
                validator.is_valid(&destination),
                kind.lists(mode),
                "{id}/{mode}: the specification accepts exactly the modes the type lists: {spec}"
            );
        }
        let mut invalid = fixture.destination(id, "append");
        invalid["write_mode"] = json!("invented_mode");
        assert!(
            !validator.is_valid(&invalid),
            "{id}: unknown modes must fail"
        );
        invalid = fixture.destination(id, "append");
        invalid["unexpected"] = json!(true);
        if let Some((_, reason)) = OPEN_SPECIFICATIONS.iter().find(|(open, _)| *open == id) {
            // A recorded divergence, not a pass: the native validation refuses the field, the
            // published specification does not say so. When the specification is closed this
            // fails, and the entry goes.
            assert!(
                validator.is_valid(&invalid),
                "{id}: the specification now refuses unknown fields: remove it from OPEN_SPECIFICATIONS ({reason})"
            );
        } else {
            assert!(
                !validator.is_valid(&invalid),
                "{id}: unknown fields must fail"
            );
        }
        // The formats of an object store are the ones its manifest lists, so a format added to
        // the manifest is accepted by the specification, or this fails.
        let manifest = runnel_core::destinations::catalog_entry(id)
            .unwrap()
            .manifest;
        for format in manifest["formats"].as_array().into_iter().flatten() {
            let mut destination = fixture.destination(id, "append");
            destination["format"] = format.clone();
            assert!(
                validator.is_valid(&destination),
                "{id}: the manifest lists the format {format} and the specification refuses it: {spec}"
            );
        }
    }
}

/// Five supported native pairs and the three unsupported mode pairs, for every compiled type.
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
        for kind in compiled_types() {
            let id = kind.id;
            fixture.write("project.json", &json!({"api_version":"runnel/v1",
                "source":{"id":"contract-source","type": if family == "api" {"api"} else {"postgres"},"manifest":"source.json"},
                "pipeline":"pipeline.json","destination":{"type":id,"config":"destination.json"}}));
            for pair in EVERY_PAIR {
                let (source_mode, destination_mode) = pair;
                // An incremental stream of a type that keeps its cursor in a control location
                // needs one the build can open.
                if source_mode == "incremental"
                    && kind.needs_control_for_incremental
                    && fixture.control_location().is_none()
                {
                    continue;
                }
                let supported = kind.accepts(pair);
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
                    &fixture.destination(id, destination_mode),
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
                    "{family}/{id}/{source_mode}/{destination_mode}: {} {}",
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr)
                );
                if !supported {
                    let errors: Vec<Value> = serde_json::from_slice(&output.stderr).unwrap();
                    let code = kind.refusal_code(pair);
                    assert!(
                        errors.iter().any(|error| error["code"] == code),
                        "{family}/{id}/{source_mode}/{destination_mode}: expected {code}, got {errors:?}"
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
    use runnel_core::destinations::{self, DestinationOperation as Operation};
    register_destinations().unwrap();

    let fixture = Fixture::new();
    let matrix = destinations::support_matrix();
    for kind in compiled_types() {
        let id = kind.id;
        if kind.specification {
            let spec = destinations::specification(id).unwrap();
            assert_eq!(spec["operation_capabilities"], matrix[id]);
        }
        assert!(matrix[id]["protocol_write"].is_null());
        for (operation, key) in [(Operation::NativeRun, "native_run")] {
            let declared = destinations::capabilities(id, operation);
            let declared = declared.expect("compiled operation");
            assert_eq!(serde_json::to_value(declared).unwrap(), matrix[id][key]);
            for pair in EVERY_PAIR {
                let (source_text, mode_text) = pair;
                let source = destinations::parse_source_mode(source_text).unwrap();
                let mode = destinations::parse_write_mode(mode_text).unwrap();
                let supported = kind.accepts(pair);
                assert_eq!(
                    declared.supports_pair(source, mode),
                    supported,
                    "{id}/{key}/{source:?}/{mode:?}"
                );
                let config = fixture.destination(id, mode_text);
                let preflight =
                    destinations::preflight_operation(id, operation, &config, &[source]);
                assert_eq!(
                    preflight.is_ok(),
                    supported,
                    "{id}/{key}/{source:?}/{mode:?}: {preflight:?}"
                );
                if let Err(refusal) = preflight {
                    // The core's own answer: one code for a mode no pair of the type holds, the
                    // pair code for a listed mode in a pair the type does not accept.
                    let code = if kind.lists(mode_text) {
                        SYNC_INCOMPATIBLE
                    } else {
                        "RNL-DESTINATION-WRITE-MODE-UNSUPPORTED"
                    };
                    assert_eq!(refusal.code, code, "{id}/{key}/{source:?}/{mode:?}");
                }
            }
            assert_eq!(
                matrix[id][key]["checkpoint"], kind.checkpoint,
                "{id}/{key}: checkpoint"
            );
            assert_eq!(
                matrix[id][key]["control_columns"],
                json!(kind.control_columns),
                "{id}/{key}: control_columns"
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
    let writers: Vec<(&str, bool)> = types()
        .iter()
        .map(|kind| (kind.id, kind.compiled))
        .collect();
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
