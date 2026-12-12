//! Schema drift (experimental) through the shipped binary against the object-store emulators.
//!
//! The same scenarios run for each store (`gcs`, `s3`, `azure_blob`), one fresh connection each:
//! additive applied and refused, removal kept and refused, widening refused by default and then
//! applied, and a breaking change refused under every policy. A refused run must write nothing and
//! must not move the cursor: the committed part of the commit pointer (the stream views and the
//! cursor states) is read back from the store and compared before and after, and the source counts
//! the requests it answers, so a refusal that read the source would show.
//!
//! Every test is `#[ignore]`d and returns early unless its emulator variable is set, as the other
//! proofs in this file are.
use super::*;

const BASE: &str = "{type: object, required: [id], properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string}}}";
const ADDED: &str = "{type: object, required: [id], properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string}, region: {type: string}}}";
const ADDED_REQUIRED: &str = "{type: object, required: [id, region], properties: {id: {type: integer}, name: {type: string}, updated_at: {type: string}, region: {type: string}}}";
const WITHOUT_NAME: &str =
    "{type: object, required: [id], properties: {id: {type: integer}, updated_at: {type: string}}}";
const ID_AS_NUMBER: &str = "{type: object, required: [id], properties: {id: {type: number}, name: {type: string}, updated_at: {type: string}}}";
const NAME_AS_INTEGER: &str = "{type: object, required: [id], properties: {id: {type: integer}, name: {type: integer}, updated_at: {type: string}}}";

const ADDITIVE: &str = "RNL-SCHEMA-DRIFT-ADDITIVE";
const REMOVAL: &str = "RNL-SCHEMA-DRIFT-REMOVAL";
const WIDENING: &str = "RNL-SCHEMA-DRIFT-WIDENING";
const BREAKING: &str = "RNL-SCHEMA-DRIFT-BREAKING";
const STREAM_KEY: &str = r#"[null,"items"]"#;

/// The source manifest of the drift scenarios: `name` has no type, so that an output schema can
/// declare it as another type without the manifest's schema refusing the document.
fn write_drift_manifest(workspace: &Workspace, source_authority: &str) {
    workspace.write(
        "manifests/drift-items/manifest.yaml",
        &format!(
            r#"api_version: runnel/v1
kind: manifest
id: drift-items
version: 0.1.0
config_schema:
  type: object
  additionalProperties: false
  properties:
    page_size: {{ type: integer, minimum: 1, maximum: 1000, default: 50 }}
    start_date: {{ type: string }}
base_url: http://{source_authority}/api/v2/
auth:
  type: none
streams:
  - name: items
    path: items
    method: GET
    primary_key: [id]
    records_path: [results]
    pagination:
      type: offset
      page_size: "{{{{ config.page_size }}}}"
      offset_param: offset
      limit_param: limit
    incremental:
      cursor_field: updated_at
      format: "%Y-%m-%d"
      start: "{{{{ config.start_date }}}}"
      start_param: updated_since
      inject_into: request_parameter
    schema:
      type: object
      properties:
        id: {{ type: integer }}
        name: {{}}
        updated_at: {{ type: string }}
      required: [id]
"#
        ),
    );
}

/// One stream written to one store, one run at a time, each with the schema and the policy it is
/// given. The connection and the prefix are its own, so scenarios do not share state.
struct Scenario<S, F: FnMut(&str) -> S> {
    workspace: Workspace,
    source: LocalHttpSource,
    destination_yaml: String,
    envs: Vec<(String, String)>,
    make_store: F,
    connection_id: String,
    prefix: String,
    runs: usize,
    rows: Vec<Value>,
}

impl<S: ProofStore + 'static, F: FnMut(&str) -> S> Scenario<S, F> {
    fn new(
        label: &str,
        name: &str,
        destination_yaml: &str,
        envs: &[(&str, &str)],
        make_store: F,
    ) -> Self {
        let rows = vec![
            json!({"id": 1, "name": "a1", "updated_at": "2026-01-02"}),
            json!({"id": 2, "name": "a2", "updated_at": "2026-01-03"}),
        ];
        let source = LocalHttpSource::start(rows.clone());
        let workspace = Workspace::new(&format!("{label}-drift-{name}"));
        write_drift_manifest(&workspace, &source.authority);
        Self {
            workspace,
            source,
            destination_yaml: destination_yaml.to_owned(),
            envs: envs
                .iter()
                .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
                .collect(),
            make_store,
            connection_id: format!("{label}-drift-{name}"),
            prefix: format!("drift-{name}"),
            runs: 0,
            rows,
        }
    }

    /// Run the connection with `schema`, the connection-wide `drift` policy and the stream's own
    /// `stream_drift` (YAML mappings, or empty). Each run first gives the source one new row, so a
    /// run that is applied has something to write.
    fn run(&mut self, schema: &str, drift: &str, stream_drift: &str) -> (Output, Value) {
        self.runs += 1;
        let id = 2 + self.runs as i64;
        self.rows.push(json!({
            "id": id,
            "name": format!("r{id}"),
            "updated_at": format!("2026-02-{:02}", id.min(28)),
        }));
        self.source.set_rows(self.rows.clone());
        let drift_line = if drift.is_empty() {
            String::new()
        } else {
            format!("  schema_drift: {drift}\n")
        };
        let stream_line = if stream_drift.is_empty() {
            String::new()
        } else {
            format!("    schema_drift: {stream_drift}\n")
        };
        let file = format!("connections/{}.yaml", self.connection_id);
        let connection = self.workspace.write(
            &file,
            &format!(
                "api_version: runnel/v1
kind: connection
id: {id}
source:
  manifest: drift-items
  config:
    page_size: 50
    start_date: \"2026-01-01\"
  network:
    insecure_http_hosts: [\"{authority}\"]
{destination}streams:
  - name: items
    sync_mode: incremental
{stream_line}output:
  prefix: {prefix}
  write_mode: append
{drift_line}  schema: {schema}
",
                id = self.connection_id,
                authority = self.source.authority,
                destination = self.destination_yaml,
                prefix = self.prefix,
            ),
        );
        let envs: Vec<(&str, &str)> = self
            .envs
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
            .collect();
        run_sync(
            &self.workspace,
            &[
                "run",
                "--json",
                "--idempotency-key",
                &format!("drift-{}", self.runs),
                "--connection",
                connection.to_str().unwrap(),
            ],
            &envs,
        )
    }

    fn requests(&self) -> usize {
        self.source.requests().len()
    }

    /// The part of the commit pointer a refused run must leave as it was: what is committed.
    fn committed(&mut self) -> Value {
        let mut store = (self.make_store)(&self.prefix);
        let object = store
            .read(&pointer_path(&self.connection_id), TIMEOUT)
            .expect("read the commit pointer")
            .expect("the commit pointer exists");
        let pointer: Value = serde_json::from_slice(&object.bytes).expect("decode the pointer");
        assert!(
            pointer["streams"].get(STREAM_KEY).is_some(),
            "the stream has a committed view: {pointer}"
        );
        json!({
            "streams": pointer["streams"],
            "cursor_states": pointer["cursor_states"],
        })
    }

    /// The rows of each part of the committed view of the stream, oldest part first, each decoded
    /// from the file the run wrote (generation, length and digest are verified by the read).
    fn parts(&mut self) -> Vec<Vec<Value>> {
        let mut store = (self.make_store)(&self.prefix);
        let raw = store
            .read(&pointer_path(&self.connection_id), TIMEOUT)
            .expect("read the commit pointer")
            .expect("the commit pointer exists");
        let pointer = decode_pointer(&raw.bytes).expect("decode the commit pointer");
        let view = pointer.streams.get(STREAM_KEY).expect("the stream view");
        let mut parts = Vec::new();
        for object in &view.objects {
            let bytes = store
                .read_output(object, 64 << 20, TIMEOUT)
                .expect("read a committed part");
            parts.push(
                runnel_formats::decode_parquet_records(&bytes, 64 << 20, 1_000_000)
                    .expect("decode a committed part"),
            );
        }
        parts
    }

    /// Run once with the base schema, so that a later run meets a committed schema.
    fn first_run(&mut self) {
        let (output, result) = self.run(BASE, "", "");
        assert_eq!(
            output.status.code(),
            Some(0),
            "{result} {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(result["status"], "succeeded", "{result}");
        assert!(changes_of(&result).is_empty(), "{result}");
    }

    /// A run that must succeed; returns its status document.
    fn succeeds(&mut self, schema: &str, drift: &str, stream_drift: &str) -> Value {
        let (output, result) = self.run(schema, drift, stream_drift);
        assert_eq!(
            output.status.code(),
            Some(0),
            "{result} {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(result["status"], "succeeded", "{result}");
        result
    }

    /// A run that must be refused by the drift policy; checks that nothing moved and returns the
    /// refusals it printed.
    fn is_refused(&mut self, schema: &str, drift: &str, stream_drift: &str) -> Vec<Value> {
        let committed = self.committed();
        let requests = self.requests();
        let (output, _) = self.run(schema, drift, stream_drift);
        assert!(
            !output.status.success(),
            "the run was not refused: {}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        let found: Vec<Value> = String::from_utf8_lossy(&output.stderr)
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .filter(|value| {
                value["code"]
                    .as_str()
                    .is_some_and(|code| code.starts_with("RNL-SCHEMA-DRIFT-"))
            })
            .collect();
        assert!(
            !found.is_empty(),
            "no schema drift refusal on stderr: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            self.committed(),
            committed,
            "a refused run changed the commit pointer"
        );
        assert_eq!(
            self.requests(),
            requests,
            "a refused run asked the source for rows"
        );
        found
    }
}

fn changes_of(result: &Value) -> Vec<(String, String)> {
    result["schema_changes"]
        .as_array()
        .map(|list| {
            list.iter()
                .map(|change| {
                    (
                        change["code"].as_str().unwrap().to_owned(),
                        change["field"].as_str().unwrap().to_owned(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

fn only(code: &str, field: &str) -> Vec<(String, String)> {
    vec![(code.to_owned(), field.to_owned())]
}

/// Every class against one store. `make_store` opens the store under a prefix.
fn drift_battery<S, F>(
    label: &str,
    destination_yaml: &str,
    envs: &[(&str, &str)],
    make_store: impl Fn() -> F,
) where
    S: ProofStore + 'static,
    F: FnMut(&str) -> S,
{
    let scenario = |name: &str| Scenario::new(label, name, destination_yaml, envs, make_store());

    // additive, applied (the default): the next run writes the new column and says so.
    let mut s = scenario("additive-apply");
    s.first_run();
    let applied = s.succeeds(ADDED, "", "");
    assert_eq!(changes_of(&applied), only(ADDITIVE, "region"), "{applied}");
    // The new part holds the column (null: the source sends no region), and the old parts, written
    // before it existed, are still read as they were.
    let parts = s.parts();
    let (old, new) = parts.split_at(parts.len() - 1);
    assert!(!old.is_empty() && !new.is_empty(), "{parts:?}");
    for row in &new[0] {
        assert!(
            row.get("region").is_some_and(Value::is_null),
            "a row of the run that added the column: {row}"
        );
    }
    for row in old.iter().flatten() {
        assert!(row.get("region").is_none_or(Value::is_null), "{row}");
    }

    // additive, refused by policy; the stream continues when the schema is declared again, and the
    // stream's own policy overrides the connection's.
    let mut s = scenario("additive-refuse");
    s.first_run();
    let found = s.is_refused(ADDED, "{additive: refuse}", "");
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0]["code"], ADDITIVE);
    assert_eq!(found[0]["field"], "region");
    let again = s.succeeds(BASE, "{additive: refuse}", "");
    assert!(changes_of(&again).is_empty(), "{again}");
    let overridden = s.succeeds(ADDED, "{additive: refuse}", "{additive: apply}");
    assert_eq!(
        changes_of(&overridden),
        only(ADDITIVE, "region"),
        "{overridden}"
    );

    // removal, kept (the default): the column stays and the run says so.
    let mut s = scenario("removal-keep");
    s.first_run();
    let kept = s.succeeds(WITHOUT_NAME, "", "");
    assert_eq!(changes_of(&kept), only(REMOVAL, "name"), "{kept}");
    // The part of the run that dropped the field reads null for it; the parts before still hold
    // the names they were written with.
    let parts = s.parts();
    let (old, new) = parts.split_at(parts.len() - 1);
    assert!(!old.is_empty() && !new.is_empty(), "{parts:?}");
    for row in &new[0] {
        assert!(
            row.get("name").is_none_or(Value::is_null),
            "a row of the run that dropped the field: {row}"
        );
    }
    assert!(
        old.iter()
            .flatten()
            .all(|row| row["name"].as_str().is_some()),
        "{old:?}"
    );

    // removal, refused by policy.
    let mut s = scenario("removal-refuse");
    s.first_run();
    let found = s.is_refused(WITHOUT_NAME, "{removal: refuse}", "");
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0]["code"], REMOVAL);
    assert_eq!(found[0]["field"], "name");

    // widening: refused by default with the old and the new type, then applied when allowed.
    let mut s = scenario("widening");
    s.first_run();
    let found = s.is_refused(ID_AS_NUMBER, "", "");
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(found[0]["code"], WIDENING);
    assert_eq!(found[0]["field"], "id");
    assert_eq!(found[0]["old_type"], "integer not null");
    assert_eq!(found[0]["new_type"], "number not null");
    let widened = s.succeeds(ID_AS_NUMBER, "{widening: apply}", "");
    assert_eq!(changes_of(&widened), only(WIDENING, "id"), "{widened}");
    // The new part stores the id as a number, the old parts keep their integers.
    let parts = s.parts();
    let (old, new) = parts.split_at(parts.len() - 1);
    assert!(!old.is_empty() && !new.is_empty(), "{parts:?}");
    assert!(
        new[0].iter().all(|row| row["id"].is_f64()),
        "ids of the widened part: {:?}",
        new[0]
    );
    assert!(
        old.iter().flatten().all(|row| row["id"].is_i64()),
        "ids of the old parts: {old:?}"
    );

    // breaking: refused under a policy that applies everything, with what to do.
    let mut s = scenario("breaking");
    s.first_run();
    for schema in [NAME_AS_INTEGER, ADDED_REQUIRED] {
        let found = s.is_refused(
            schema,
            "{additive: apply, removal: keep, widening: apply}",
            "",
        );
        assert_eq!(found.len(), 1, "{found:?}");
        assert_eq!(found[0]["code"], BREAKING);
        assert_eq!(found[0]["stream"], STREAM_KEY);
        let message = found[0]["message"].as_str().unwrap();
        assert!(message.contains("Nothing was written"), "{message}");
        let action = found[0]["action"].as_str().unwrap();
        assert!(action.contains("runnel state reset"), "{action}");
        assert!(action.contains("new stream name"), "{action}");
    }
    let found = s.is_refused(NAME_AS_INTEGER, "", "");
    assert_eq!(found[0]["field"], "name");
    assert_eq!(found[0]["old_type"], "string");
    assert_eq!(found[0]["new_type"], "integer");
    // The refused runs left the stream able to continue under its committed schema.
    s.succeeds(BASE, "", "");
}

mod gcs {
    use super::*;
    use runnel_gcs_client::GoogleStorageClient;

    #[test]
    #[ignore = "needs the floci-gcp emulator"]
    fn gcs_schema_drift_proof() {
        if std::env::var_os("RUNNEL_TEST_FLOCI_GCP").is_none() {
            eprintln!("gcs_schema_drift_proof: skipped, no floci-gcp emulator");
            return;
        }
        let endpoint = std::env::var("RUNNEL_FLOCI_GCP_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:4588".to_owned());
        runnel_gcs::register_gcs().unwrap();
        let bucket = crate::gcs_proof::create_bucket(&endpoint);
        let dest = format!(
            "destination:\n  manifest: gcs\n  config:\n    bucket: {bucket}\n    format: parquet\n"
        );
        drift_battery(
            "gcs",
            &dest,
            &[("RUNNEL_GCS_LOOPBACK_ENDPOINT", &endpoint)],
            || {
                let (bucket, endpoint) = (bucket.clone(), endpoint.clone());
                move |prefix: &str| {
                    ObjectStore::new(
                        bucket.clone(),
                        GoogleStorageClient::loopback(&endpoint).expect("loopback gcs"),
                    )
                    .in_prefix(prefix)
                }
            },
        );
    }
}

#[cfg(feature = "s3")]
mod s3 {
    use super::*;
    use runnel_s3::S3StorageClient;

    #[test]
    #[ignore = "needs the floci AWS emulator (RUNNEL_TEST_FLOCI_AWS=1)"]
    fn s3_schema_drift_proof() {
        if std::env::var("RUNNEL_TEST_FLOCI_AWS").ok().as_deref() != Some("1") {
            eprintln!("s3_schema_drift_proof: skipped, no floci AWS emulator");
            return;
        }
        let endpoint = std::env::var("FLOCI_AWS_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:4566".to_owned());
        runnel_s3::register_s3().unwrap();
        let bucket = crate::s3_proof::create_bucket(&endpoint);
        let dest = format!(
            "destination:\n  manifest: s3\n  config:\n    bucket: {bucket}\n    region: us-east-1\n    endpoint: {endpoint}\n    allow_insecure_loopback: true\n    format: parquet\n"
        );
        drift_battery(
            "s3",
            &dest,
            &[
                ("AWS_ACCESS_KEY_ID", "test"),
                ("AWS_SECRET_ACCESS_KEY", "test"),
            ],
            || {
                let (bucket, endpoint) = (bucket.clone(), endpoint.clone());
                move |prefix: &str| {
                    ObjectStore::new(
                        bucket.clone(),
                        S3StorageClient::loopback(&endpoint).expect("loopback s3"),
                    )
                    .in_prefix(prefix)
                }
            },
        );
    }
}

#[cfg(feature = "azure")]
mod azure {
    use super::*;
    use crate::azure_proof::{ACCOUNT, KEY_DEFAULT, KEY_ENV};
    use runnel_azure_blob::AzureBlobConfig;

    #[test]
    #[ignore = "needs the floci-az emulator (RUNNEL_TEST_FLOCI_AZ)"]
    fn azure_schema_drift_proof() {
        let Ok(base) = std::env::var("RUNNEL_TEST_FLOCI_AZ") else {
            eprintln!("azure_schema_drift_proof: skipped, no floci-az emulator");
            return;
        };
        let key = std::env::var(KEY_ENV).unwrap_or_else(|_| KEY_DEFAULT.to_owned());
        runnel_azure_blob::register_azure_blob().unwrap();
        runnel_core::secrets::register_syntax(std::sync::Arc::new(runnel_core::secrets::EnvSyntax));
        let container = crate::azure_proof::create_container(&base);
        let dest = format!(
            "destination:\n  manifest: azure_blob\n  config:\n    account: {ACCOUNT}\n    container: {container}\n    endpoint: {base}\n    allow_insecure_loopback: true\n    auth: shared_key\n    format: parquet\n  secrets:\n    secret: env:{KEY_ENV}\n"
        );
        let config_doc = json!({
            "type": "azure_blob",
            "account": ACCOUNT,
            "container": container,
            "endpoint": base,
            "allow_insecure_loopback": true,
            "auth": "shared_key",
            "secret": format!("env:{KEY_ENV}"),
            "format": "parquet",
            "write_mode": "overwrite",
            "schema": {"type": "object"}
        });
        let config =
            std::sync::Arc::new(AzureBlobConfig::parse(&config_doc).expect("parse azure config"));
        drift_battery("azure", &dest, &[(KEY_ENV, &key)], || {
            let (container, key) = (container.clone(), key.clone());
            let config = std::sync::Arc::clone(&config);
            move |prefix: &str| {
                let client = config
                    .build_client(Some(&key), runnel_http::current_egress_policy)
                    .expect("build azure client");
                ObjectStore::new(container.clone(), client).in_prefix(prefix)
            }
        });
    }
}
