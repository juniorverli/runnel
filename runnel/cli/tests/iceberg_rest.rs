#![cfg(all(feature = "iceberg", feature = "http"))]

//! The catalog paths of `table: iceberg`: a generic REST catalog and BigLake, driven through the
//! publication's own functions. The catalog is a fake transport that records every request; the
//! secret, the commit control and the objects are fakes too. No network and no cloud.

#[path = "unit/tests.rs"]
#[allow(dead_code)]
mod tests;

// `tests/unit/tests.rs` checks this against the BigQuery adapter when that feature is on.
#[cfg(feature = "bigquery")]
#[allow(dead_code)]
const BIGQUERY_COMMIT_PREFIX: &str = "bigquery-commits";

/// Native manifests of the sources these tests read: they run in builds without the Airbyte
/// importer.
const NATIVE_ITEMS: &str = r#"{"api_version":"runnel/v1","kind":"manifest","id":"iceberg-source","version":"0.1.0","base_url":"https://example.invalid/","check":{"stream_names":["items"]},"streams":[{"name":"items","path":"items","records_path":["items"],"schema":{"type":"object","properties":{"id":{"type":"integer"}}}}]}"#;
const NATIVE_INCREMENTAL_ITEMS: &str = r#"{"api_version":"runnel/v1","kind":"manifest","id":"iceberg-source","version":"0.1.0","base_url":"https://example.invalid/","check":{"stream_names":["items"]},"streams":[{"name":"items","path":"items","primary_key":["id"],"records_path":["items"],"incremental":{"cursor_field":"updated_at","format":"%Y-%m-%dT%H:%M:%SZ","start":"2026-01-01T00:00:00Z"},"schema":{"type":"object","properties":{"id":{"type":"integer"},"updated_at":{"type":"string","format":"date-time"}}}}]}"#;

use runnel_core::ValidatedConfiguration;
use runnel_core::commit::{
    CasResult, CommitControlPort, CommitError, CommitPointer, StreamView, VersionedObject,
};
use runnel_core::execution::{ExecutionError, ObjectPort, SecretPort, SecretValue};
use runnel_core::mapping::OutputIdentity;
use runnel_formats::iceberg::IcebergFieldIds;
use runnel_gcp_auth::{BigQueryAccessToken, GoogleAuthError, GoogleTokenPort};
use runnel_iceberg::publish::PublishOutcome;
use runnel_iceberg::rest::{BearerToken, CatalogHttpPort, CatalogHttpResponse, CatalogMethod};
use runnel_iceberg::{CatalogError, TableObjectRead};
use runnel_runtime::iceberg_publication::{
    TablePublication, forget_pre_run, maintain_destination_with, open_biglake, outcome_line,
    pending_for_idle, pre_run_field_ids, prepare_catalog_with, publish_committed,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tests::{FixtureDir, load_files};

const URI: &str = "https://catalog.example.com/api/catalog";
const BIGLAKE_URI: &str = "https://biglake.googleapis.com/iceberg/v1/restcatalog";
const WAREHOUSE: &str = "bl://projects/example-project/catalogs/runnel-iceberg-test";
const REFERENCE: &str = "projects/example-project/secrets/iceberg-rest/versions/latest";
const METADATA: &str =
    "gs://warehouse-bucket/warehouse/example_records/metadata/00000.metadata.json";
const CANARY: &str = "canary-7f3a9c";

/// The binary's registrations: the GCS destination and the Iceberg table rules.
// The same signature as the binary's `register_destinations`, so the shared support module
// (`tests/unit/tests.rs`) compiles against either one.
fn register_destinations() -> Result<(), &'static str> {
    runnel_gcs::register_gcs().unwrap();
    #[cfg(feature = "s3")]
    runnel_s3::register_s3().unwrap();
    #[cfg(feature = "azure")]
    runnel_azure_blob::register_azure_blob().unwrap();
    runnel_iceberg::register();
    Ok(())
}

/// One request the fake catalog received: method, URL, the bearer it carried and its body.
#[derive(Clone, Debug, PartialEq)]
struct Sent {
    method: CatalogMethod,
    url: String,
    bearer: Option<String>,
    body: Option<String>,
}

/// A catalog that serves one namespace and one table in memory: the config, the table, and its
/// commits. Every request is recorded, with the bearer it carried.
#[derive(Clone, Default)]
struct Catalog {
    sent: Arc<Mutex<Vec<Sent>>>,
    table: Arc<Mutex<Option<Value>>>,
    /// Apply a commit's new snapshot and `main` ref to the stored table, as a catalog does. Off by
    /// default: most tests read the commit request only.
    apply_commits: bool,
    /// Where a created table lives, when it is not the gs:// warehouse of the default.
    store_location: Option<String>,
}

impl Catalog {
    fn requests(&self) -> Vec<Sent> {
        self.sent.lock().unwrap().clone()
    }
}

impl CatalogHttpPort for Catalog {
    fn send(
        &mut self,
        method: CatalogMethod,
        url: &str,
        token: Option<&BearerToken>,
        body: Option<Vec<u8>>,
        _content_type: &str,
        _timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError> {
        let body_value: Option<Value> = body
            .as_ref()
            .and_then(|bytes| serde_json::from_slice(bytes).ok());
        self.sent.lock().unwrap().push(Sent {
            method,
            url: url.to_owned(),
            bearer: token.map(|token| token.expose().to_owned()),
            body: body.map(|bytes| String::from_utf8_lossy(&bytes).into_owned()),
        });
        let reply = |status: u16, value: Value| CatalogHttpResponse {
            status,
            body: serde_json::to_vec(&value).unwrap(),
        };
        if method == CatalogMethod::Post && url.ends_with("/v1/oauth/tokens") {
            return Ok(reply(
                200,
                json!({"access_token": "tok-oauth", "token_type": "bearer", "expires_in": 3600}),
            ));
        }
        if method == CatalogMethod::Get && url.contains("/v1/config") {
            return Ok(reply(200, json!({"overrides": {"prefix": "prefix-1"}})));
        }
        let mut table = self.table.lock().unwrap();
        let table_path = "/namespaces/raw/tables/example_records";
        Ok(match method {
            CatalogMethod::Get if url.ends_with(table_path) => match table.as_ref() {
                Some(metadata) => reply(
                    200,
                    json!({"metadata-location": METADATA, "metadata": metadata}),
                ),
                None => reply(404, json!({})),
            },
            CatalogMethod::Post if url.ends_with("/namespaces") => reply(200, json!({})),
            CatalogMethod::Post if url.ends_with("/namespaces/raw/tables") => {
                // A new table takes the schema the publication sent, with field IDs and schema ID 0.
                let mut schema = body_value
                    .as_ref()
                    .and_then(|body| body.get("schema"))
                    .cloned()
                    .unwrap_or_else(|| json!({"fields": []}));
                if let Some(fields) = schema.get_mut("fields").and_then(Value::as_array_mut) {
                    for (index, field) in fields.iter_mut().enumerate() {
                        field["id"] = json!(index + 1);
                    }
                }
                schema["schema-id"] = json!(0);
                let last_column = schema["fields"].as_array().map_or(0, Vec::len);
                let metadata = json!({
                    "format-version": 2,
                    "table-uuid": "7a0c5bd8",
                    "location": self.store_location.clone().unwrap_or_else(|| {
                        "gs://warehouse-bucket/warehouse/example_records".to_owned()
                    }),
                    "last-sequence-number": 0,
                    "last-column-id": last_column,
                    "refs": {},
                    "current-schema-id": 0,
                    "schemas": [schema],
                });
                *table = Some(metadata.clone());
                reply(
                    200,
                    json!({"metadata-location": METADATA, "metadata": metadata}),
                )
            }
            CatalogMethod::Post if url.ends_with(table_path) => {
                if self.apply_commits
                    && let (Some(metadata), Some(updates)) = (
                        table.as_mut(),
                        body_value
                            .as_ref()
                            .and_then(|body| body["updates"].as_array()),
                    )
                {
                    for update in updates {
                        match update["action"].as_str() {
                            Some("add-snapshot") => {
                                if !metadata["snapshots"].is_array() {
                                    metadata["snapshots"] = json!([]);
                                }
                                metadata["snapshots"]
                                    .as_array_mut()
                                    .unwrap()
                                    .push(update["snapshot"].clone());
                            }
                            Some("set-snapshot-ref") => {
                                let name = update["ref-name"].as_str().unwrap_or("main").to_owned();
                                metadata["refs"][name] = json!({
                                    "snapshot-id": update["snapshot-id"],
                                    "type": update["type"],
                                });
                            }
                            _ => {}
                        }
                    }
                }
                reply(200, json!({"metadata-location": METADATA}))
            }
            _ => reply(404, json!({})),
        })
    }
}

/// A secret port that answers every reference with one text.
struct Secret(String);

impl SecretPort for Secret {
    fn access(
        &mut self,
        _resource: &str,
        _timeout: Duration,
    ) -> Result<SecretValue, ExecutionError> {
        Ok(SecretValue {
            version: "1".to_owned(),
            value: self.0.clone(),
        })
    }
}

/// A commit control that serves one committed pointer, with an empty view of the selected stream.
struct Control {
    pointer: Vec<u8>,
}

impl CommitControlPort for Control {
    fn read(&mut self, _: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(Some(VersionedObject {
            bytes: self.pointer.clone(),
            generation: 7,
        }))
    }

    fn create_immutable(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, CommitError> {
        Err(CommitError::StoreFailure)
    }

    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        Err(CommitError::StoreFailure)
    }
}

/// Objects written by the publication: the manifest and the manifest list. Their bytes are kept, so a
/// later publication reads the previous snapshot's manifest list back.
#[derive(Default)]
struct Objects {
    written: Vec<String>,
    bytes: std::collections::BTreeMap<String, Vec<u8>>,
}

impl ObjectPort for Objects {
    fn put(
        &mut self,
        path: &str,
        data: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        self.written.push(path.to_owned());
        self.bytes.insert(path.to_owned(), data);
        Ok(self.written.len() as u64)
    }
}

impl runnel_iceberg::TableObjectRead for Objects {
    fn read_table_object(
        &mut self,
        path: &str,
        max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Vec<u8>, ExecutionError> {
        self.bytes
            .get(path)
            .filter(|bytes| bytes.len() <= max_bytes)
            .cloned()
            .ok_or(ExecutionError::Configuration)
    }
}

/// A Google application default token for the BigLake path.
struct AdcToken;

impl GoogleTokenPort for AdcToken {
    fn access_token(&mut self, _timeout: Duration) -> Result<BigQueryAccessToken, GoogleAuthError> {
        BigQueryAccessToken::from_value("tok-adc")
    }
}

/// A run's configuration: one stream into the table, with the given catalog object.
fn loaded_with(catalog: &str) -> ValidatedConfiguration {
    loaded_for("gcs", catalog).unwrap()
}

/// [`loaded_with`] for a destination of the given type, or the refusal that loading it ends in.
fn loaded_for(
    destination_type: &str,
    catalog: &str,
) -> Result<ValidatedConfiguration, runnel_core::ValidationFailure> {
    loaded_located(destination_type, catalog, "")
}

/// [`loaded_for`] with more fields in the `iceberg` block, written as `,"name":value` text.
fn loaded_located(
    destination_type: &str,
    catalog: &str,
    iceberg_fields: &str,
) -> Result<ValidatedConfiguration, runnel_core::ValidationFailure> {
    let fixture = FixtureDir::new();
    let source = fixture.write("manifest.json", NATIVE_ITEMS);
    let pipeline = fixture.write(
        "pipeline.json",
        r#"{"id":"iceberg-test","streams":[{"name":"items","sync_mode":"full_refresh"}]}"#,
    );
    let destination = fixture.write(
        "destination.json",
        &format!(
            r#"{{"type":"{destination_type}","bucket":"warehouse-bucket","format":"parquet","write_mode":"append","table":"iceberg","iceberg":{{"catalog":{catalog},"namespace":"raw","table":"example_records"{iceberg_fields}}},"schema":{{"type":"object","properties":{{"id":{{"type":"integer"}}}}}}}}"#
        ),
    );
    load_files(&source, &pipeline, &destination)
}

/// The same document for an `azure_blob` destination: a container and a storage account, and no
/// bucket. The identity of the instance metadata service needs no secret, so the document names none.
#[cfg(feature = "azure")]
fn loaded_azure(catalog: &str) -> Result<ValidatedConfiguration, runnel_core::ValidationFailure> {
    let fixture = FixtureDir::new();
    let source = fixture.write("manifest.json", NATIVE_ITEMS);
    let pipeline = fixture.write(
        "pipeline.json",
        r#"{"id":"iceberg-test","streams":[{"name":"items","sync_mode":"full_refresh"}]}"#,
    );
    let destination = fixture.write(
        "destination.json",
        &format!(
            r#"{{"type":"azure_blob","container":"warehouse","account":"examplestorage","auth":"managed_identity","format":"parquet","write_mode":"append","table":"iceberg","iceberg":{{"catalog":{catalog},"namespace":"raw","table":"example_records"}},"schema":{{"type":"object","properties":{{"id":{{"type":"integer"}}}}}}}}"#
        ),
    );
    load_files(&source, &pipeline, &destination)
}

/// A pointer that commits the selected stream with no objects, so the publication has no data files.
fn control_for(loaded: &ValidatedConfiguration) -> Control {
    let key = loaded
        .plan
        .selected_stream_descriptors()
        .first()
        .expect("one selected stream")
        .stream_key
        .clone();
    let mut pointer = CommitPointer::empty();
    pointer.streams.insert(
        key.clone(),
        StreamView {
            identity: OutputIdentity {
                schema: "items".to_owned(),
                format: "parquet".to_owned(),
            },
            objects: Vec::new(),
            segments: Vec::new(),
            previous_identities: Vec::new(),
            identity_reset: false,
        },
    );
    pointer.history.push(committed_run("run-committed", &key));
    Control {
        pointer: serde_json::to_vec(&pointer).unwrap(),
    }
}

/// The REST catalog object of a document, with the auth fragment given.
fn rest_catalog(auth: &str) -> String {
    format!(r#"{{"type":"rest","uri":"{URI}"{auth}}}"#)
}

/// Runs the pre-run read and the publication for one run, as the binary does around a commit.
/// `run` is unique to the test: the pre-run registry is process-wide.
fn run_once(catalog: &Catalog, loaded: &ValidatedConfiguration, secret: &str, run: &str) {
    let prepared = prepare_catalog_with(loaded, &mut Secret(secret.to_owned()), catalog.clone())
        .expect("the credential resolves");
    pre_run_field_ids(loaded, run, prepared).expect("the table is read before the run");
    let published = publish_committed(
        &mut control_for(loaded),
        &mut Objects::default(),
        loaded,
        run,
    )
    .expect("the snapshot is published after the commit");
    assert_eq!(published.len(), 1, "one stream, one table");
    let outcome = &published[0].outcome;
    assert!(
        matches!(outcome, Ok(PublishOutcome::Published { .. })),
        "{outcome:?}"
    );
}

#[test]
fn iceberg_rest_run_uses_the_document_uri_and_auth() {
    const RUN: &str = "run-bearer";
    let loaded = loaded_with(&rest_catalog(&format!(
        r#","auth":{{"type":"bearer"}},"credentials_ref":"{REFERENCE}""#
    )));
    let catalog = Catalog::default();
    let mut secrets = Secret(format!(r#"{{"token":"tok-bearer-{CANARY}"}}"#));
    let prepared = prepare_catalog_with(&loaded, &mut secrets, catalog.clone())
        .expect("the credential resolves");
    assert!(catalog.requests().is_empty(), "opening reads nothing");

    let ids = pre_run_field_ids(&loaded, RUN, prepared).expect("the table is read before the run");
    let key = loaded.plan.selected_stream_descriptors()[0]
        .stream_key
        .clone();
    // The table did not exist, so the run created it before it wrote, and takes the IDs the catalog holds.
    let created = catalog
        .table
        .lock()
        .unwrap()
        .clone()
        .expect("the run creates its table before it writes");
    assert_eq!(
        ids,
        Some(BTreeMap::from([(
            key,
            IcebergFieldIds::from_metadata(&created)
        )]))
    );
    let mut objects = Objects::default();
    let published = publish_committed(&mut control_for(&loaded), &mut objects, &loaded, RUN)
        .expect("the snapshot is published after the commit");
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].table, "example_records");
    assert!(matches!(
        published[0].outcome,
        Ok(PublishOutcome::Published { .. })
    ));
    assert_eq!(
        outcome_line(&published[0]),
        "iceberg table example_records: snapshot published"
    );

    let requests = catalog.requests();
    assert!(
        requests
            .iter()
            .all(|request| request.url.starts_with(&format!("{URI}/v1/"))),
        "every request goes to the document's uri: {requests:?}"
    );
    let token = format!("tok-bearer-{CANARY}");
    assert!(
        requests
            .iter()
            .all(|request| request.bearer.as_deref() == Some(token.as_str())),
        "every request carries the secret's token"
    );
    let first_read = requests
        .iter()
        .position(|request| {
            request.method == CatalogMethod::Get && request.url.ends_with("/tables/example_records")
        })
        .expect("the table is read");
    let commit = requests
        .iter()
        .position(|request| {
            request.method == CatalogMethod::Post
                && request.url.ends_with("/tables/example_records")
        })
        .expect("the snapshot is committed");
    assert!(first_read < commit, "the read precedes the commit");
    assert!(
        requests
            .iter()
            .all(|request| !request.url.contains("biglake")),
        "no request goes to the BigLake host"
    );
}

/// An `s3` destination publishes to a table in its own bucket: the metadata objects go under the
/// table's prefix and the snapshot's manifest list is named with the s3:// scheme.
#[cfg(feature = "s3")]
#[test]
fn iceberg_an_s3_destination_publishes_to_an_s3_table() {
    const RUN: &str = "run-s3";
    let loaded =
        loaded_for("s3", &rest_catalog("")).expect("an s3 destination takes an Iceberg table");
    let catalog = Catalog {
        store_location: Some("s3://warehouse-bucket/warehouse/example_records".to_owned()),
        ..Catalog::default()
    };
    run_once(&catalog, &loaded, "", RUN);
    let commit = catalog
        .requests()
        .into_iter()
        .rev()
        .find(|request| {
            request.method == CatalogMethod::Post
                && request.url.ends_with("/tables/example_records")
        })
        .expect("the snapshot is committed");
    let body: Value = serde_json::from_str(commit.body.as_deref().unwrap_or_default()).unwrap();
    let snapshot = body["updates"]
        .as_array()
        .and_then(|updates| {
            updates
                .iter()
                .find(|update| update["action"] == "add-snapshot")
        })
        .map(|update| update["snapshot"].clone())
        .expect("the commit adds a snapshot");
    let list = snapshot["manifest-list"].as_str().unwrap_or_default();
    assert!(
        list.starts_with("s3://warehouse-bucket/warehouse/example_records/"),
        "{list}"
    );
}

/// A table whose location is in another bucket than the `s3` destination's is refused before the
/// run writes a data file.
#[cfg(feature = "s3")]
#[test]
fn iceberg_an_s3_destination_refuses_a_table_in_another_bucket_or_store() {
    for (run, location) in [
        (
            "run-s3-other-bucket",
            "s3://other-bucket/warehouse/example_records",
        ),
        (
            "run-s3-gs",
            "gs://warehouse-bucket/warehouse/example_records",
        ),
    ] {
        let loaded = loaded_for("s3", &rest_catalog("")).expect("loads");
        let catalog = Catalog {
            store_location: Some(location.to_owned()),
            ..Catalog::default()
        };
        let prepared = prepare_catalog_with(&loaded, &mut Secret(String::new()), catalog.clone())
            .expect("the catalog opens");
        let refused = pre_run_field_ids(&loaded, run, prepared);
        assert!(refused.is_err(), "{location}");
        forget_pre_run(run);
    }
}

/// An `s3` destination cannot publish to a BigLake catalog, which fronts Cloud Storage only.
#[cfg(feature = "s3")]
#[test]
fn iceberg_an_s3_destination_refuses_a_biglake_catalog() {
    let catalog =
        format!(r#"{{"type":"biglake","uri":"{BIGLAKE_URI}","warehouse":"{WAREHOUSE}"}}"#);
    assert!(loaded_for("s3", &catalog).is_err());
}

/// The authority of an `abfss://` location: the container and the storage account of the destination.
#[cfg(feature = "azure")]
const ABFSS_TABLE: &str =
    "abfss://warehouse@examplestorage.dfs.core.windows.net/warehouse/example_records";

/// An `azure_blob` destination publishes to a table in its own container: the metadata objects go
/// under the table's prefix and the snapshot's manifest list is named with the abfss:// scheme.
#[cfg(feature = "azure")]
#[test]
fn iceberg_an_azure_destination_publishes_to_an_abfss_table() {
    const RUN: &str = "run-azure";
    let loaded =
        loaded_azure(&rest_catalog("")).expect("an azure_blob destination takes an Iceberg table");
    let catalog = Catalog {
        store_location: Some(ABFSS_TABLE.to_owned()),
        ..Catalog::default()
    };
    run_once(&catalog, &loaded, "", RUN);
    let commit = catalog
        .requests()
        .into_iter()
        .rev()
        .find(|request| {
            request.method == CatalogMethod::Post
                && request.url.ends_with("/tables/example_records")
        })
        .expect("the snapshot is committed");
    let body: Value = serde_json::from_str(commit.body.as_deref().unwrap_or_default()).unwrap();
    let snapshot = body["updates"]
        .as_array()
        .and_then(|updates| {
            updates
                .iter()
                .find(|update| update["action"] == "add-snapshot")
        })
        .map(|update| update["snapshot"].clone())
        .expect("the commit adds a snapshot");
    let list = snapshot["manifest-list"].as_str().unwrap_or_default();
    assert!(list.starts_with(&format!("{ABFSS_TABLE}/")), "{list}");
}

/// A table whose location is in another container, another account or another store than the
/// `azure_blob` destination's is refused before the run writes a data file.
#[cfg(feature = "azure")]
#[test]
fn iceberg_an_azure_destination_refuses_a_table_in_another_container_account_or_store() {
    for (run, location) in [
        (
            "run-azure-other-container",
            "abfss://other@examplestorage.dfs.core.windows.net/warehouse/example_records",
        ),
        (
            "run-azure-other-account",
            "abfss://warehouse@otheraccount.dfs.core.windows.net/warehouse/example_records",
        ),
        ("run-azure-gs", "gs://warehouse/warehouse/example_records"),
        ("run-azure-s3", "s3://warehouse/warehouse/example_records"),
    ] {
        let loaded = loaded_azure(&rest_catalog("")).expect("loads");
        let catalog = Catalog {
            store_location: Some(location.to_owned()),
            ..Catalog::default()
        };
        let prepared = prepare_catalog_with(&loaded, &mut Secret(String::new()), catalog.clone())
            .expect("the catalog opens");
        let refused = pre_run_field_ids(&loaded, run, prepared);
        assert!(refused.is_err(), "{location}");
        forget_pre_run(run);
    }
}

/// An `azure_blob` destination cannot publish to a BigLake catalog, which fronts Cloud Storage only.
#[cfg(feature = "azure")]
#[test]
fn iceberg_an_azure_destination_refuses_a_biglake_catalog() {
    let catalog =
        format!(r#"{{"type":"biglake","uri":"{BIGLAKE_URI}","warehouse":"{WAREHOUSE}"}}"#);
    assert!(loaded_azure(&catalog).is_err());
}

#[test]
fn iceberg_rest_oauth2_posts_the_form_once_and_reuses_the_token() {
    const RUN: &str = "run-oauth";
    let loaded = loaded_with(&rest_catalog(&format!(
        r#","auth":{{"type":"oauth2","scope":"catalog:read"}},"credentials_ref":"{REFERENCE}""#
    )));
    let catalog = Catalog::default();
    let secret = format!(r#"{{"client_id":"id-{CANARY}","client_secret":"secret-{CANARY}"}}"#);
    run_once(&catalog, &loaded, &secret, RUN);

    let requests = catalog.requests();
    let token_posts: Vec<&Sent> = requests
        .iter()
        .filter(|request| request.url.ends_with("/v1/oauth/tokens"))
        .collect();
    assert_eq!(token_posts.len(), 1, "the form is posted once for the run");
    assert_eq!(
        token_posts[0].bearer, None,
        "the token request carries no bearer"
    );
    let form = token_posts[0].body.as_deref().unwrap_or_default();
    assert!(form.contains("grant_type=client_credentials"));
    assert!(form.contains(&format!("client_id=id-{CANARY}")));
    assert!(form.contains("scope=catalog%3Aread"));
    let catalog_requests: Vec<&Sent> = requests
        .iter()
        .filter(|request| !request.url.ends_with("/v1/oauth/tokens"))
        .collect();
    assert!(!catalog_requests.is_empty());
    assert!(
        catalog_requests
            .iter()
            .all(|request| request.bearer.as_deref() == Some("tok-oauth")),
        "every catalog request reuses the one token"
    );
}

/// A `sigv4` catalog authenticates in its transport, not with a bearer: the client opens it and
/// every request goes to the Glue host with no `Authorization` bearer from the catalog layer. The
/// destination is an `s3` one, which only a build with the `s3` feature registers.
#[cfg(feature = "s3")]
#[test]
fn iceberg_rest_sigv4_sends_no_bearer_and_reads_the_account_as_the_warehouse() {
    const RUN: &str = "run-sigv4";
    const GLUE: &str = "https://glue.us-east-1.amazonaws.com/iceberg";
    // AWS Glue registers tables stored in Amazon S3, so the destination is an s3 one.
    let loaded = loaded_located(
        "s3",
        &format!(
            r#"{{"type":"rest","uri":"{GLUE}","warehouse":"123456789012","auth":{{"type":"sigv4","region":"us-east-1","service":"glue"}}}}"#
        ),
        r#","table_location":"s3://warehouse-bucket/glue""#,
    )
    .expect("an s3 destination takes a glue catalog");
    let catalog = Catalog {
        store_location: Some("s3://warehouse-bucket/glue/example_records".to_owned()),
        ..Catalog::default()
    };
    run_once(&catalog, &loaded, "", RUN);
    let requests = catalog.requests();
    assert!(!requests.is_empty());
    assert!(
        requests
            .iter()
            .all(|request| request.bearer.is_none() && request.url.starts_with(GLUE)),
        "{requests:?}"
    );
    assert!(
        requests
            .iter()
            .any(|request| request.url == format!("{GLUE}/v1/config?warehouse=123456789012")),
        "the account id is the config warehouse"
    );
}

#[test]
fn iceberg_rest_none_sends_no_authorization() {
    const RUN: &str = "run-none";
    let loaded = loaded_with(&rest_catalog(""));
    let catalog = Catalog::default();
    run_once(&catalog, &loaded, "", RUN);
    let requests = catalog.requests();
    assert!(!requests.is_empty());
    assert!(requests.iter().all(|request| request.bearer.is_none()));
    assert!(
        requests
            .iter()
            .all(|request| request.url.starts_with(&format!("{URI}/v1/")))
    );
}

#[test]
fn iceberg_rest_secret_json_is_strict() {
    let oauth = loaded_with(&rest_catalog(&format!(
        r#","auth":{{"type":"oauth2"}},"credentials_ref":"{REFERENCE}""#
    )));
    let bearer = loaded_with(&rest_catalog(&format!(
        r#","auth":{{"type":"bearer"}},"credentials_ref":"{REFERENCE}""#
    )));
    let refused = [
        (
            &oauth,
            format!(r#"{{"client_id":"a","client_secret":"{CANARY}","extra":"x"}}"#),
        ),
        (
            &oauth,
            format!(r#"{{"client_id":"a","client_secret_typo":"{CANARY}"}}"#),
        ),
        (
            &oauth,
            format!(r#"{{"client_id":"a","client_id":"b","client_secret":"{CANARY}"}}"#),
        ),
        (&oauth, r#"{"client_id":"a"}"#.to_owned()),
        (
            &oauth,
            format!(r#"{{"client_id":"a","client_secret":7,"x":"{CANARY}"}}"#),
        ),
        (&oauth, format!(r#"not json {CANARY}"#)),
        (&bearer, format!(r#"{{"token":"{CANARY}","extra":1}}"#)),
        (
            &bearer,
            format!(r#"{{"token":"{CANARY}","token":"again"}}"#),
        ),
        (&bearer, format!(r#"{{"token":"has space {CANARY}"}}"#)),
    ];
    for (loaded, secret) in refused {
        let catalog = Catalog::default();
        let error = prepare_catalog_with(loaded, &mut Secret(secret), catalog.clone())
            .err()
            .expect("a malformed credential is refused");
        assert!(
            !error.contains(CANARY),
            "the message names no value: {error}"
        );
        assert!(
            catalog.requests().is_empty(),
            "nothing is sent for a refused credential"
        );
    }
}

#[test]
fn iceberg_biglake_uses_the_document_uri_and_the_adc_token() {
    let catalog = Catalog::default();
    let biglake = open_biglake(BIGLAKE_URI, WAREHOUSE, catalog.clone(), AdcToken)
        .expect("the BigLake catalog opens");
    let mut biglake = biglake;
    biglake
        .load_table("raw", "example_records", Duration::from_secs(5))
        .expect("the table reads");
    let requests = catalog.requests();
    assert!(
        requests[0]
            .url
            .starts_with(&format!("{BIGLAKE_URI}/v1/config?warehouse="))
    );
    assert!(
        requests
            .iter()
            .all(|request| request.bearer.as_deref() == Some("tok-adc"))
    );
}

/// A catalog with a table per name in the one namespace, served in memory. Every request is recorded.
/// A commit applies its snapshot to the table, so a later read sees `main`; a table named in
/// `refusing` gets a 409 for its commits. A commit checks its `assert-ref-snapshot-id` and
/// `assert-current-schema-id` requirements and answers 409 when one fails. A table named in `racing`
/// gets a concurrent publication first: its snapshot takes `main` before the commit's requirements
/// are checked, so the commit that read the table before it is refused, as a lost race is.
#[derive(Clone, Default)]
struct Tables {
    sent: Arc<Mutex<Vec<Sent>>>,
    tables: Arc<Mutex<BTreeMap<String, Value>>>,
    refusing: Arc<Mutex<BTreeSet<String>>>,
    racing: Arc<Mutex<BTreeSet<String>>>,
}

impl Tables {
    fn requests(&self) -> Vec<Sent> {
        self.sent.lock().unwrap().clone()
    }

    /// The requests with this method whose URL ends with `suffix`.
    fn matching(&self, method: CatalogMethod, suffix: &str) -> Vec<Sent> {
        self.requests()
            .into_iter()
            .filter(|request| request.method == method && request.url.ends_with(suffix))
            .collect()
    }

    /// The table's metadata as the catalog holds it.
    fn metadata_of(&self, name: &str) -> Value {
        self.tables.lock().unwrap()[name].clone()
    }

    /// The IDs of the table's snapshots, in ascending order.
    fn snapshot_ids(&self, name: &str) -> Vec<i64> {
        let mut ids: Vec<i64> = self.metadata_of(name)["snapshots"]
            .as_array()
            .unwrap()
            .iter()
            .map(|snapshot| snapshot["snapshot-id"].as_i64().unwrap())
            .collect();
        ids.sort_unstable();
        ids
    }

    /// The snapshot `main` names, if the table has one.
    fn main_of(&self, name: &str) -> Option<i64> {
        self.metadata_of(name)["refs"]["main"]["snapshot-id"].as_i64()
    }

    /// Names a snapshot the table already holds by a tag or a branch ref.
    fn set_ref(&self, name: &str, reference: &str, snapshot: i64, kind: &str) {
        self.tables.lock().unwrap().get_mut(name).unwrap()["refs"][reference] =
            json!({"snapshot-id": snapshot, "type": kind});
    }

    /// Moves `main` to a snapshot the table already holds, as a rollback does.
    fn set_main(&self, name: &str, snapshot: i64) {
        self.tables.lock().unwrap().get_mut(name).unwrap()["refs"]["main"] =
            json!({"snapshot-id": snapshot, "type": "branch"});
    }
}

impl CatalogHttpPort for Tables {
    fn send(
        &mut self,
        method: CatalogMethod,
        url: &str,
        token: Option<&BearerToken>,
        body: Option<Vec<u8>>,
        _content_type: &str,
        _timeout: Duration,
    ) -> Result<CatalogHttpResponse, CatalogError> {
        let body_value: Option<Value> = body
            .as_ref()
            .and_then(|bytes| serde_json::from_slice(bytes).ok());
        self.sent.lock().unwrap().push(Sent {
            method,
            url: url.to_owned(),
            bearer: token.map(|token| token.expose().to_owned()),
            body: body.map(|bytes| String::from_utf8_lossy(&bytes).into_owned()),
        });
        let reply = |status: u16, value: Value| CatalogHttpResponse {
            status,
            body: serde_json::to_vec(&value).unwrap(),
        };
        if method == CatalogMethod::Get && url.contains("/v1/config") {
            return Ok(reply(200, json!({"overrides": {"prefix": "prefix-1"}})));
        }
        let mut tables = self.tables.lock().unwrap();
        let location_of = |name: &str| format!("gs://warehouse-bucket/warehouse/{name}");
        let metadata_location =
            |name: &str| format!("{}/metadata/00000.metadata.json", location_of(name));
        let named = url.split("/namespaces/raw/tables/").nth(1);
        Ok(match (method, named) {
            (CatalogMethod::Get, Some(name)) => match tables.get(name) {
                Some(metadata) => reply(
                    200,
                    json!({"metadata-location": metadata_location(name), "metadata": metadata}),
                ),
                None => reply(404, json!({})),
            },
            (CatalogMethod::Post, None) if url.ends_with("/namespaces") => reply(200, json!({})),
            (CatalogMethod::Post, None) if url.ends_with("/namespaces/raw/tables") => {
                let body = body_value.expect("a create body");
                let name = body["name"].as_str().unwrap().to_owned();
                let mut schema = body["schema"].clone();
                for (index, field) in schema["fields"]
                    .as_array_mut()
                    .unwrap()
                    .iter_mut()
                    .enumerate()
                {
                    field["id"] = json!(index + 1);
                }
                schema["schema-id"] = json!(0);
                let last_column = schema["fields"].as_array().map_or(0, Vec::len);
                let location = body["location"]
                    .as_str()
                    .map_or_else(|| location_of(&name), str::to_owned);
                let metadata = json!({
                    "format-version": 2,
                    "table-uuid": format!("uuid-{name}"),
                    "location": location,
                    "last-sequence-number": 0,
                    "last-column-id": last_column,
                    "refs": {},
                    "snapshots": [],
                    "current-schema-id": 0,
                    "schemas": [schema],
                });
                tables.insert(name.clone(), metadata.clone());
                reply(
                    200,
                    json!({"metadata-location": metadata_location(&name), "metadata": metadata}),
                )
            }
            (CatalogMethod::Post, Some(name)) => {
                if self.refusing.lock().unwrap().contains(name) {
                    return Ok(reply(409, json!({})));
                }
                let body = body_value.expect("a commit body");
                let table = tables
                    .get_mut(name)
                    .expect("a commit to a table that exists");
                if self.racing.lock().unwrap().remove(name) {
                    // A concurrent publication commits after the caller read the table: `main` moves on.
                    let next = table["snapshots"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .filter_map(|snapshot| snapshot["snapshot-id"].as_i64())
                        .max()
                        .unwrap_or(0)
                        + 1;
                    table["snapshots"]
                        .as_array_mut()
                        .unwrap()
                        .push(json!({"snapshot-id": next, "sequence-number": next, "manifest-list": "gs://warehouse-bucket/warehouse/concurrent.avro", "summary": {"operation": "append"}}));
                    table["refs"]["main"] = json!({"snapshot-id": next, "type": "branch"});
                }
                // The requirements hold only for the state the caller read.
                for requirement in body["requirements"].as_array().into_iter().flatten() {
                    let holds = match requirement["type"].as_str() {
                        Some("assert-ref-snapshot-id") => {
                            let reference = requirement["ref"].as_str().unwrap_or("main");
                            table["refs"][reference]["snapshot-id"] == requirement["snapshot-id"]
                        }
                        Some("assert-current-schema-id") => {
                            table["current-schema-id"] == requirement["current-schema-id"]
                        }
                        _ => true,
                    };
                    if !holds {
                        return Ok(reply(409, json!({})));
                    }
                }
                for update in body["updates"].as_array().unwrap() {
                    if update["action"] == "add-snapshot" {
                        table["snapshots"]
                            .as_array_mut()
                            .expect("a table lists its snapshots")
                            .push(update["snapshot"].clone());
                    }
                    if update["action"] == "set-snapshot-ref" {
                        table["refs"]["main"] =
                            json!({"snapshot-id": update["snapshot-id"], "type": "branch"});
                        table["last-sequence-number"] = update["snapshot-id"].clone();
                    }
                    if update["action"] == "remove-snapshots" {
                        let removed: Vec<i64> = update["snapshot-ids"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .filter_map(Value::as_i64)
                            .collect();
                        table["snapshots"]
                            .as_array_mut()
                            .expect("a table lists its snapshots")
                            .retain(|snapshot| {
                                !removed.contains(&snapshot["snapshot-id"].as_i64().unwrap_or(0))
                            });
                    }
                }
                reply(200, json!({"metadata-location": metadata_location(name)}))
            }
            _ => reply(404, json!({})),
        })
    }
}

/// A run that selects `users` and `orders`, each with a schema of its own, into the table `table`.
fn two_streams_loaded(table: &str) -> ValidatedConfiguration {
    let fixture = FixtureDir::new();
    let stream = |name: &str, properties: &str| {
        format!(
            r#"{{"name":"{name}","path":"{name}","records_path":["items"],"schema":{{"type":"object","properties":{properties}}}}}"#
        )
    };
    let users = r#"{"id":{"type":"integer"},"email":{"type":"string"}}"#;
    let orders = r#"{"order_id":{"type":"integer"},"status":{"type":"string"}}"#;
    let source = fixture.write(
        "manifest.json",
        &format!(
            r#"{{"api_version":"runnel/v1","kind":"manifest","id":"iceberg-source","version":"0.1.0","base_url":"https://example.invalid/","check":{{"stream_names":["users"]}},"streams":[{},{}]}}"#,
            stream("users", users),
            stream("orders", orders)
        ),
    );
    let pipeline = fixture.write(
        "pipeline.json",
        &format!(
            r#"{{"id":"iceberg-test","streams":[{{"name":"users","sync_mode":"full_refresh","schema":{{"type":"object","properties":{users}}}}},{{"name":"orders","sync_mode":"full_refresh","schema":{{"type":"object","properties":{orders}}}}}]}}"#
        ),
    );
    let destination = fixture.write(
        "destination.json",
        &format!(
            r#"{{"type":"gcs","bucket":"warehouse-bucket","format":"parquet","write_mode":"append","table":"iceberg","iceberg":{{"catalog":{{"type":"rest","uri":"{URI}"}},"namespace":"raw","table":"{table}","table_location":"gs://warehouse-bucket/tables/lake"}},"schema":{{"type":"object","properties":{{"id":{{"type":"integer"}}}}}}}}"#
        ),
    );
    load_files(&source, &pipeline, &destination).unwrap()
}

/// A pointer that commits one data file per selected stream: 3 records for the first, 2 for the second.
/// The history entry a run leaves when it commits `stream`.
fn committed_run(run_id: &str, stream: &str) -> runnel_core::commit::CommittedRun {
    runnel_core::commit::CommittedRun {
        repair_id: None,
        source_schema_observation: None,
        run_id: run_id.to_owned(),
        attempt_id: "attempt-committed".to_owned(),
        stream: stream.to_owned(),
        mode: runnel_core::commit::WriteMode::Append,
        source_mode: runnel_core::commit::SourceSyncMode::FullRefresh,
        objects: Vec::new(),
        prepared_record: None,
    }
}

fn control_for_streams(loaded: &ValidatedConfiguration) -> Control {
    let mut pointer = CommitPointer::empty();
    for (stream, records) in loaded
        .plan
        .selected_stream_descriptors()
        .iter()
        .zip([3_u64, 2])
    {
        pointer.streams.insert(
            stream.stream_key.clone(),
            StreamView {
                identity: OutputIdentity {
                    schema: "items".to_owned(),
                    format: "parquet".to_owned(),
                },
                objects: vec![runnel_core::commit::ObjectRef {
                    path: format!("data/stream-{}/part-0.parquet", stream.source_index),
                    generation: 1,
                    sha256: "0".repeat(64),
                    bytes: 100,
                    records,
                }],
                segments: Vec::new(),
                previous_identities: Vec::new(),
                identity_reset: false,
            },
        );
        // A commit appends a history entry, so a pointer that holds a view has one.
        pointer
            .history
            .push(committed_run("run-committed", &stream.stream_key));
    }
    Control {
        pointer: serde_json::to_vec(&pointer).unwrap(),
    }
}

/// A run that fails after it created its tables leaves them empty. The next run finds them, creates nothing,
/// takes the same field IDs, and publishes its snapshot to each table.
#[test]
fn iceberg_a_run_that_fails_after_creating_its_tables_leaves_them_for_the_next_run() {
    let loaded = two_streams_loaded("ice_{stream}");
    let catalog = Tables::default();
    let created =
        |catalog: &Tables| catalog.matching(CatalogMethod::Post, "/namespaces/raw/tables");
    let prepared =
        prepare_catalog_with(&loaded, &mut Secret(String::new()), catalog.clone()).unwrap();
    let first = pre_run_field_ids(&loaded, "run-fails-1", prepared)
        .unwrap()
        .expect("an Iceberg destination loads field IDs");
    assert_eq!(
        created(&catalog).len(),
        2,
        "both tables exist before the run writes"
    );
    // The first run fails here: nothing is published.
    let prepared =
        prepare_catalog_with(&loaded, &mut Secret(String::new()), catalog.clone()).unwrap();
    let next = pre_run_field_ids(&loaded, "run-fails-2", prepared)
        .unwrap()
        .expect("an Iceberg destination loads field IDs");
    assert_eq!(created(&catalog).len(), 2, "the next run creates nothing");
    assert_eq!(
        first, next,
        "the next run takes the IDs the first run created"
    );
    let outcomes = publish_committed(
        &mut control_for_streams(&loaded),
        &mut Objects::default(),
        &loaded,
        "run-fails-2",
    )
    .expect("the pointer is read once for both streams");
    let lines: Vec<String> = outcomes.iter().map(outcome_line).collect();
    assert_eq!(
        lines,
        [
            "iceberg table ice_users: snapshot published".to_owned(),
            "iceberg table ice_orders: snapshot published".to_owned(),
        ]
    );
}

/// The table's schema moves between a run's pre-run read and its publication: the publication is refused, as
/// it was for a table that existed before the run, and nothing is committed for that stream.
#[test]
fn iceberg_a_schema_that_moves_after_the_pre_run_read_is_refused_not_committed() {
    let loaded = two_streams_loaded("ice_{stream}");
    let catalog = Tables::default();
    let prepared =
        prepare_catalog_with(&loaded, &mut Secret(String::new()), catalog.clone()).unwrap();
    pre_run_field_ids(&loaded, "run-moves-1", prepared).unwrap();
    // Another writer adds a column to `ice_users` after the run read its IDs.
    {
        let mut tables = catalog.tables.lock().unwrap();
        let table = tables.get_mut("ice_users").expect("created before the run");
        let mut schema = table["schemas"][0].clone();
        schema["schema-id"] = json!(1);
        schema["fields"].as_array_mut().unwrap().push(json!({
            "id": 99, "name": "added_later", "required": false, "type": "string"
        }));
        table["schemas"].as_array_mut().unwrap().push(schema);
        table["current-schema-id"] = json!(1);
        table["last-column-id"] = json!(99);
    }
    let outcomes = publish_committed(
        &mut control_for_streams(&loaded),
        &mut Objects::default(),
        &loaded,
        "run-moves-1",
    )
    .expect("the pointer is read once for both streams");
    let lines: Vec<String> = outcomes.iter().map(outcome_line).collect();
    assert!(
        lines[0].starts_with("iceberg table ice_users: publication pending (")
            && lines[0].contains("the table's schema changed during the run"),
        "{}",
        lines[0]
    );
    assert_eq!(lines[1], "iceberg table ice_orders: snapshot published");
}

fn field_names(schema: &Value) -> BTreeSet<String> {
    schema["fields"]
        .as_array()
        .unwrap()
        .iter()
        .map(|field| field["name"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn iceberg_publishes_each_stream_to_its_own_table() {
    let loaded = two_streams_loaded("ice_{stream}");
    let catalog = Tables::default();
    let refusing = Arc::clone(&catalog.refusing);
    refusing.lock().unwrap().insert("ice_orders".to_owned());

    // Run one: the catalog refuses the commit of `ice_orders`.
    let prepared =
        prepare_catalog_with(&loaded, &mut Secret(String::new()), catalog.clone()).unwrap();
    let ids = pre_run_field_ids(&loaded, "run-tables-1", prepared)
        .unwrap()
        .expect("an Iceberg destination loads field IDs");
    let keys: Vec<String> = loaded
        .plan
        .selected_stream_descriptors()
        .iter()
        .map(|stream| stream.stream_key.clone())
        .collect();
    assert_eq!(
        ids.keys().cloned().collect::<BTreeSet<_>>(),
        keys.iter().cloned().collect()
    );
    assert_eq!(
        catalog
            .matching(CatalogMethod::Get, "/tables/ice_users")
            .len(),
        1
    );
    assert_eq!(
        catalog
            .matching(CatalogMethod::Get, "/tables/ice_orders")
            .len(),
        1
    );
    let mut objects = Objects::default();
    let first = publish_committed(
        &mut control_for_streams(&loaded),
        &mut objects,
        &loaded,
        "run-tables-1",
    )
    .expect("the pointer is read once for both streams");
    let lines: Vec<String> = first.iter().map(outcome_line).collect();
    assert_eq!(
        lines,
        [
            "iceberg table ice_users: snapshot published".to_owned(),
            "iceberg table ice_orders: publication pending (RNL-ICEBERG-PUBLICATION-STALE); the next successful run publishes the full view".to_owned(),
        ]
    );
    // One catalog served both phases and both streams: its configuration was read once.
    assert_eq!(
        catalog
            .requests()
            .iter()
            .filter(|request| request.url.contains("/v1/config"))
            .count(),
        1
    );

    // Each stream created its own table, with its own schema, under its own location.
    let creates = catalog.matching(CatalogMethod::Post, "/namespaces/raw/tables");
    assert_eq!(creates.len(), 2);
    let created = |name: &str| -> Value {
        creates
            .iter()
            .map(|request| serde_json::from_str::<Value>(request.body.as_deref().unwrap()).unwrap())
            .find(|body| body["name"] == name)
            .unwrap_or_else(|| panic!("{name} was created"))
    };
    let users = created("ice_users");
    let orders = created("ice_orders");
    assert_eq!(
        field_names(&users["schema"]),
        [
            "_runnel_extracted_at",
            "_runnel_generation_id",
            "_runnel_loaded_at",
            "_runnel_metadata_json",
            "_runnel_raw_id",
            "email",
            "id",
            "_runnel_data_json"
        ]
        .map(str::to_owned)
        .into()
    );
    assert_eq!(
        field_names(&orders["schema"]),
        [
            "_runnel_extracted_at",
            "_runnel_generation_id",
            "_runnel_loaded_at",
            "_runnel_metadata_json",
            "_runnel_raw_id",
            "order_id",
            "_runnel_data_json",
            "status"
        ]
        .map(str::to_owned)
        .into()
    );
    assert_eq!(
        users["location"],
        "gs://warehouse-bucket/tables/lake/ice_users"
    );
    assert_eq!(
        orders["location"],
        "gs://warehouse-bucket/tables/lake/ice_orders"
    );

    // Each table got its own manifest, and a commit that carries its own files.
    let manifests = |table: &str| {
        objects
            .written
            .iter()
            .filter(|path| path.starts_with(&format!("tables/lake/{table}/metadata/")))
            .count()
    };
    assert_eq!((manifests("ice_users"), manifests("ice_orders")), (2, 2));
    let commits = |table: &str| catalog.matching(CatalogMethod::Post, &format!("/tables/{table}"));
    let users_commit = commits("ice_users");
    assert_eq!(users_commit.len(), 1);
    assert!(
        users_commit[0]
            .body
            .as_deref()
            .unwrap()
            .contains(r#""total-records":"3""#)
    );
    let orders_commit = commits("ice_orders");
    assert_eq!(orders_commit.len(), 1, "the refused commit was tried once");
    assert!(
        orders_commit[0]
            .body
            .as_deref()
            .unwrap()
            .contains(r#""total-records":"2""#)
    );

    // Run two: the catalog accepts. The published stream is already published; the other follows.
    refusing.lock().unwrap().clear();
    let prepared =
        prepare_catalog_with(&loaded, &mut Secret(String::new()), catalog.clone()).unwrap();
    pre_run_field_ids(&loaded, "run-tables-2", prepared).unwrap();
    let second = publish_committed(
        &mut control_for_streams(&loaded),
        &mut objects,
        &loaded,
        "run-tables-2",
    )
    .expect("the pointer is read");
    let lines: Vec<String> = second.iter().map(outcome_line).collect();
    assert_eq!(
        lines,
        [
            "iceberg table ice_users: snapshot already published".to_owned(),
            "iceberg table ice_orders: snapshot published".to_owned(),
        ]
    );
    assert_eq!(
        commits("ice_users").len(),
        1,
        "an already published table is not committed again"
    );
    assert_eq!(commits("ice_orders").len(), 2);
}

// The maintenance command, `runnel iceberg maintain`, over the same in-memory REST catalog. A run
// publishes generations through the append path, so the table holds real snapshots to expire.

/// The table the maintenance tests publish to, and the path its commits go to.
const TABLE: &str = "example_records";

/// A commit control that serves one pointer at one generation. The publication reads the generation
/// as the snapshot ID.
struct Generation {
    pointer: Vec<u8>,
    generation: u64,
}

impl CommitControlPort for Generation {
    fn read(&mut self, _: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
        Ok(Some(VersionedObject {
            bytes: self.pointer.clone(),
            generation: self.generation,
        }))
    }

    fn create_immutable(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, CommitError> {
        Err(CommitError::StoreFailure)
    }

    fn compare_and_swap(
        &mut self,
        _: &str,
        _: Option<u64>,
        _: Vec<u8>,
        _: Duration,
    ) -> Result<CasResult, CommitError> {
        Err(CommitError::StoreFailure)
    }
}

/// The pointer at `generation`: each selected stream holds `generation` one-record files, so every
/// generation is the append of the one before it.
fn pointer_at(loaded: &ValidatedConfiguration, generation: u64) -> Vec<u8> {
    let mut pointer = CommitPointer::empty();
    for stream in loaded.plan.selected_stream_descriptors() {
        let objects: Vec<runnel_core::commit::ObjectRef> = (1..=generation)
            .map(|index| runnel_core::commit::ObjectRef {
                path: format!("data/stream-{}/part-{index}.parquet", stream.source_index),
                generation: 1,
                sha256: "0".repeat(64),
                bytes: 100,
                records: 1,
            })
            .collect();
        pointer.streams.insert(
            stream.stream_key.clone(),
            StreamView {
                identity: OutputIdentity {
                    schema: "items".to_owned(),
                    format: "parquet".to_owned(),
                },
                objects,
                segments: Vec::new(),
                previous_identities: Vec::new(),
                identity_reset: false,
            },
        );
        pointer.history.push(committed_run(
            &format!("run-{generation}"),
            &stream.stream_key,
        ));
    }
    serde_json::to_vec(&pointer).unwrap()
}

/// One run's publication of `generation` through the REST fake: the run reads the table's field IDs
/// before it writes, then publishes the view its pointer holds.
fn publish_generation(
    catalog: &Tables,
    loaded: &ValidatedConfiguration,
    objects: &mut Objects,
    run: &str,
    generation: u64,
) -> Vec<TablePublication> {
    let prepared = prepare_catalog_with(loaded, &mut Secret(String::new()), catalog.clone())
        .expect("the catalog opens");
    pre_run_field_ids(loaded, run, prepared).expect("the table is read before the run");
    let mut control = Generation {
        pointer: pointer_at(loaded, generation),
        generation,
    };
    publish_committed(&mut control, objects, loaded, run).expect("the view is published")
}

/// Publishes generations `1..=count`, each under its own run ID built from `prefix`.
fn publish_generations(
    catalog: &Tables,
    loaded: &ValidatedConfiguration,
    objects: &mut Objects,
    prefix: &str,
    count: u64,
) {
    for generation in 1..=count {
        let outcomes = publish_generation(
            catalog,
            loaded,
            objects,
            &format!("{prefix}-{generation}"),
            generation,
        );
        assert!(
            outcomes.iter().all(|publication| matches!(
                publication.outcome,
                Ok(PublishOutcome::Published { .. })
            )),
            "generation {generation}: {outcomes:?}"
        );
    }
}

/// `runnel iceberg maintain` over the REST fake, with the given retention: everything it reports.
fn maintain_report(
    catalog: &Tables,
    loaded: &ValidatedConfiguration,
    retain: usize,
) -> Result<runnel_runtime::iceberg_publication::MaintenanceReport, String> {
    maintain_destination_with(loaded, &mut Secret(String::new()), catalog.clone(), retain)
}

/// The lines of a run that no table refused, or the codes of the refusals joined by commas.
fn maintain(
    catalog: &Tables,
    loaded: &ValidatedConfiguration,
    retain: usize,
) -> Result<Vec<String>, String> {
    let report = maintain_report(catalog, loaded, retain)?;
    if report.refused.is_empty() {
        Ok(report.lines)
    } else {
        Err(report.refused.join(","))
    }
}

/// The bodies of the commits the table received, in order.
fn commit_bodies(catalog: &Tables) -> Vec<Value> {
    catalog
        .matching(CatalogMethod::Post, &format!("/tables/{TABLE}"))
        .iter()
        .map(|request| serde_json::from_str(request.body.as_deref().unwrap()).unwrap())
        .collect()
}

#[test]
fn iceberg_maintain_expires_to_the_retained_count_and_asserts_main() {
    let loaded = loaded_with(&rest_catalog(""));
    let catalog = Tables::default();
    publish_generations(
        &catalog,
        &loaded,
        &mut Objects::default(),
        "maintain-expire",
        6,
    );
    assert_eq!(catalog.snapshot_ids(TABLE), [1, 2, 3, 4, 5, 6]);

    let lines = maintain(&catalog, &loaded, 2).expect("maintenance succeeds");
    assert_eq!(
        lines,
        ["iceberg table example_records: expired 4 snapshot references".to_owned()]
    );
    assert_eq!(
        catalog.snapshot_ids(TABLE),
        [5, 6],
        "main and the newest two stay"
    );
    assert_eq!(
        catalog.main_of(TABLE),
        Some(6),
        "the current snapshot stays"
    );
    let expire = commit_bodies(&catalog)
        .pop()
        .expect("the expiry is committed");
    assert_eq!(
        expire["requirements"],
        json!([{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 6}])
    );
    assert_eq!(
        expire["updates"],
        json!([{"action": "remove-snapshots", "snapshot-ids": [4, 3, 2, 1]}])
    );
}

#[test]
fn iceberg_maintain_keeps_main_when_main_is_not_among_the_newest() {
    // The documented rule is "keeps main and the newest N": a main moved back by a rollback stays,
    // and the newest N stay besides it.
    let loaded = loaded_with(&rest_catalog(""));
    let catalog = Tables::default();
    publish_generations(
        &catalog,
        &loaded,
        &mut Objects::default(),
        "maintain-rollback",
        4,
    );
    catalog.set_main(TABLE, 2);

    let lines = maintain(&catalog, &loaded, 1).expect("maintenance succeeds");
    assert_eq!(
        lines,
        ["iceberg table example_records: expired 2 snapshot references".to_owned()]
    );
    assert_eq!(catalog.snapshot_ids(TABLE), [2, 4]);
    assert_eq!(catalog.main_of(TABLE), Some(2));
}

#[test]
fn iceberg_maintain_refuses_a_lost_race_as_stale_and_leaves_the_retry_to_the_next_run() {
    // Refused, not retried in place: a concurrent publication moves `main` before the commit, the
    // commit answers 409, and the command fails with RNL-ICEBERG-PUBLICATION-STALE without removing
    // anything. The next run expires from the state it finds.
    let loaded = loaded_with(&rest_catalog(""));
    let catalog = Tables::default();
    publish_generations(
        &catalog,
        &loaded,
        &mut Objects::default(),
        "maintain-race",
        4,
    );
    let commits = commit_bodies(&catalog).len();
    catalog.racing.lock().unwrap().insert(TABLE.to_owned());

    let error = maintain(&catalog, &loaded, 2).expect_err("a commit that lost the race is refused");
    assert_eq!(error, "RNL-ICEBERG-PUBLICATION-STALE");
    let refused = commit_bodies(&catalog);
    assert_eq!(
        refused.len(),
        commits + 1,
        "the refused commit was sent once"
    );
    assert_eq!(
        refused.last().unwrap()["requirements"],
        json!([{"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 4}]),
        "the refused commit asserted the snapshot it had read"
    );
    assert_eq!(
        catalog.snapshot_ids(TABLE),
        [1, 2, 3, 4, 5],
        "the concurrent snapshot stays and nothing is removed"
    );
    assert_eq!(catalog.main_of(TABLE), Some(5));

    let lines = maintain(&catalog, &loaded, 2).expect("the next run succeeds");
    assert_eq!(
        lines,
        ["iceberg table example_records: expired 3 snapshot references".to_owned()]
    );
    assert_eq!(catalog.snapshot_ids(TABLE), [4, 5]);
}

#[test]
fn iceberg_maintain_deletes_no_object_and_commits_only_the_snapshot_removal() {
    // The documented rule is that expiry deletes no object. The expired snapshots' manifest lists stay
    // in storage as orphans, and the command's only write is the one removal commit.
    let loaded = loaded_with(&rest_catalog(""));
    let catalog = Tables::default();
    let mut objects = Objects::default();
    publish_generations(&catalog, &loaded, &mut objects, "maintain-orphans", 5);
    let orphans: Vec<String> = catalog.metadata_of(TABLE)["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|snapshot| snapshot["snapshot-id"].as_i64().unwrap() <= 3)
        .map(|snapshot| {
            snapshot["manifest-list"]
                .as_str()
                .unwrap()
                .trim_start_matches("gs://warehouse-bucket/")
                .to_owned()
        })
        .collect();
    assert_eq!(orphans.len(), 3);
    assert!(
        orphans.iter().all(|path| objects.bytes.contains_key(path)),
        "each expired snapshot wrote its manifest list"
    );
    let written = objects.written.len();
    let sent = catalog.requests().len();

    maintain(&catalog, &loaded, 2).expect("maintenance succeeds");

    let posts: Vec<Sent> = catalog.requests()[sent..]
        .iter()
        .filter(|request| request.method == CatalogMethod::Post)
        .cloned()
        .collect();
    assert_eq!(posts.len(), 1, "one commit and no other write");
    let commit: Value = serde_json::from_str(posts[0].body.as_deref().unwrap()).unwrap();
    assert_eq!(
        commit["updates"],
        json!([{"action": "remove-snapshots", "snapshot-ids": [3, 2, 1]}]),
        "the only update removes snapshot references"
    );
    assert_eq!(objects.written.len(), written, "no object is written");
    assert!(
        orphans.iter().all(|path| objects.bytes.contains_key(path)),
        "the expired snapshots' manifest lists stay in storage"
    );
}

#[test]
fn iceberg_maintain_leaves_a_table_under_the_default_retention_alone() {
    // The command keeps 20 snapshots unless told otherwise, so a table with fewer is not committed.
    let loaded = loaded_with(&rest_catalog(""));
    let catalog = Tables::default();
    publish_generations(
        &catalog,
        &loaded,
        &mut Objects::default(),
        "maintain-default",
        5,
    );

    let lines = maintain(&catalog, &loaded, 20).expect("maintenance succeeds");
    assert_eq!(
        lines,
        ["iceberg table example_records: no snapshot to expire".to_owned()]
    );
    assert_eq!(catalog.snapshot_ids(TABLE), [1, 2, 3, 4, 5]);
    assert_eq!(
        commit_bodies(&catalog).len(),
        5,
        "only the five publications committed"
    );
}

#[test]
fn iceberg_maintain_run_twice_is_a_no_op_the_second_time() {
    let loaded = loaded_with(&rest_catalog(""));
    let catalog = Tables::default();
    publish_generations(
        &catalog,
        &loaded,
        &mut Objects::default(),
        "maintain-twice",
        5,
    );
    maintain(&catalog, &loaded, 2).expect("the first run succeeds");
    let metadata = catalog.metadata_of(TABLE);
    let commits = commit_bodies(&catalog).len();

    let lines = maintain(&catalog, &loaded, 2).expect("the second run succeeds");
    assert_eq!(
        lines,
        ["iceberg table example_records: no snapshot to expire".to_owned()]
    );
    assert_eq!(
        commit_bodies(&catalog).len(),
        commits,
        "the second run commits nothing"
    );
    assert_eq!(
        catalog.metadata_of(TABLE),
        metadata,
        "the table is unchanged"
    );
}

#[test]
fn iceberg_append_after_maintenance_carries_the_kept_snapshot_manifests() {
    // Expiry removes references only. The next append reads the kept snapshot's manifest list and
    // carries it, so it lists no file again.
    let loaded = loaded_with(&rest_catalog(""));
    let catalog = Tables::default();
    let mut objects = Objects::default();
    publish_generations(&catalog, &loaded, &mut objects, "maintain-append", 4);
    maintain(&catalog, &loaded, 1).expect("maintenance succeeds");
    assert_eq!(catalog.snapshot_ids(TABLE), [4]);

    let outcomes = publish_generation(&catalog, &loaded, &mut objects, "maintain-append-5", 5);
    assert!(
        matches!(
            outcomes[0].outcome,
            Ok(PublishOutcome::Published { relist: None, .. })
        ),
        "{outcomes:?}"
    );
    assert_eq!(catalog.snapshot_ids(TABLE), [4, 5]);
    assert_eq!(catalog.main_of(TABLE), Some(5));
    let appended = catalog.metadata_of(TABLE)["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|snapshot| snapshot["snapshot-id"] == 5)
        .unwrap()["summary"]["operation"]
        .clone();
    assert_eq!(appended, "append");
}

#[test]
fn iceberg_maintain_reports_the_tables_it_expired_before_a_refused_one() {
    // Two tables, in declaration order users then orders. Orders loses a race. Users was expired
    // before that: its line is printed, and the refusal of orders follows it. The next run reports
    // users as having nothing left to expire, and expires orders.
    let loaded = two_streams_loaded("ice_{stream}");
    let catalog = Tables::default();
    publish_generations(
        &catalog,
        &loaded,
        &mut Objects::default(),
        "maintain-tables",
        4,
    );
    catalog
        .racing
        .lock()
        .unwrap()
        .insert("ice_orders".to_owned());

    let report = maintain_report(&catalog, &loaded, 2).expect("the run reports every table");
    assert_eq!(
        report.lines,
        [
            "iceberg table ice_users: expired 2 snapshot references".to_owned(),
            "iceberg table ice_orders: refused (RNL-ICEBERG-PUBLICATION-STALE)".to_owned(),
        ]
    );
    assert_eq!(report.refused, ["RNL-ICEBERG-PUBLICATION-STALE"]);
    assert_eq!(catalog.snapshot_ids("ice_users"), [3, 4]);
    assert_eq!(catalog.snapshot_ids("ice_orders"), [1, 2, 3, 4, 5]);

    let lines = maintain(&catalog, &loaded, 2).expect("the next run succeeds");
    assert_eq!(
        lines,
        [
            "iceberg table ice_users: no snapshot to expire".to_owned(),
            "iceberg table ice_orders: expired 3 snapshot references".to_owned(),
        ]
    );
    assert_eq!(catalog.snapshot_ids("ice_orders"), [4, 5]);
}

#[test]
fn iceberg_maintain_goes_on_to_the_later_tables_after_a_refused_one() {
    // Users, the first table, loses a race. Orders still gets its expiry in the same run.
    let loaded = two_streams_loaded("ice_{stream}");
    let catalog = Tables::default();
    publish_generations(
        &catalog,
        &loaded,
        &mut Objects::default(),
        "maintain-later",
        4,
    );
    catalog
        .racing
        .lock()
        .unwrap()
        .insert("ice_users".to_owned());

    let report = maintain_report(&catalog, &loaded, 2).expect("the run reports every table");
    assert_eq!(
        report.lines,
        [
            "iceberg table ice_users: refused (RNL-ICEBERG-PUBLICATION-STALE)".to_owned(),
            "iceberg table ice_orders: expired 2 snapshot references".to_owned(),
        ]
    );
    assert_eq!(report.refused, ["RNL-ICEBERG-PUBLICATION-STALE"]);
    assert_eq!(catalog.snapshot_ids("ice_users"), [1, 2, 3, 4, 5]);
    assert_eq!(catalog.snapshot_ids("ice_orders"), [3, 4]);
}

#[test]
fn iceberg_maintain_on_a_table_that_was_never_published_warns_and_is_not_a_failure() {
    // A scheduled job on a fresh destination runs before the first publication. The table does not
    // exist yet, so there is nothing to expire: one warning line, no refusal, nothing committed.
    let loaded = loaded_with(&rest_catalog(""));
    let catalog = Tables::default();

    let report = maintain_report(&catalog, &loaded, 20).expect("an unpublished table is no error");
    assert_eq!(
        report.lines,
        [
            "iceberg table example_records: warning: not published yet, nothing to expire"
                .to_owned()
        ]
    );
    assert!(report.refused.is_empty(), "{:?}", report.refused);
    assert!(
        catalog
            .requests()
            .iter()
            .all(|request| request.method == CatalogMethod::Get),
        "the run only read the catalog"
    );
}

#[test]
fn iceberg_maintain_skips_an_unpublished_table_and_expires_the_published_one() {
    let loaded = two_streams_loaded("ice_{stream}");
    let catalog = Tables::default();
    publish_generations(
        &catalog,
        &loaded,
        &mut Objects::default(),
        "maintain-fresh",
        4,
    );
    catalog.tables.lock().unwrap().remove("ice_users");

    let report = maintain_report(&catalog, &loaded, 2).expect("the run reports every table");
    assert_eq!(
        report.lines,
        [
            "iceberg table ice_users: warning: not published yet, nothing to expire".to_owned(),
            "iceberg table ice_orders: expired 2 snapshot references".to_owned(),
        ]
    );
    assert!(report.refused.is_empty());
}

#[test]
fn iceberg_maintain_keeps_every_snapshot_a_tag_or_a_branch_names() {
    // A tag and a second branch point at old snapshots. Expiry keeps them in addition to the newest
    // two, so no ref dangles, and it still asserts `main` (and the other refs, so a ref that moved
    // between the read and the commit refuses the commit).
    let loaded = loaded_with(&rest_catalog(""));
    let catalog = Tables::default();
    publish_generations(
        &catalog,
        &loaded,
        &mut Objects::default(),
        "maintain-refs",
        6,
    );
    catalog.set_ref(TABLE, "release-1", 1, "tag");
    catalog.set_ref(TABLE, "audit", 2, "branch");

    let lines = maintain(&catalog, &loaded, 2).expect("maintenance succeeds");
    assert_eq!(
        lines,
        ["iceberg table example_records: expired 2 snapshot references".to_owned()]
    );
    assert_eq!(
        catalog.snapshot_ids(TABLE),
        [1, 2, 5, 6],
        "the tag, the branch and the newest two stay"
    );
    let metadata = catalog.metadata_of(TABLE);
    assert_eq!(metadata["refs"]["release-1"]["snapshot-id"], 1);
    assert_eq!(metadata["refs"]["audit"]["snapshot-id"], 2);
    let expire = commit_bodies(&catalog)
        .pop()
        .expect("the expiry is committed");
    assert_eq!(
        expire["updates"],
        json!([{"action": "remove-snapshots", "snapshot-ids": [4, 3]}])
    );
    assert_eq!(
        expire["requirements"],
        json!([
            {"type": "assert-ref-snapshot-id", "ref": "main", "snapshot-id": 6},
            {"type": "assert-ref-snapshot-id", "ref": "audit", "snapshot-id": 2},
            {"type": "assert-ref-snapshot-id", "ref": "release-1", "snapshot-id": 1},
        ])
    );
}

#[test]
fn an_idle_run_publishes_a_pending_snapshot_once_and_then_asks_the_catalog_nothing_more() {
    let loaded = loaded_with(&rest_catalog(&format!(
        r#","auth":{{"type":"bearer"}},"credentials_ref":"{REFERENCE}""#
    )));
    let catalog = Catalog {
        apply_commits: true,
        ..Catalog::default()
    };
    let secret = format!(r#"{{"token":"tok-idle-{CANARY}"}}"#);
    // `run-committed` committed (see `control_for`), but its snapshot never reached the catalog: the
    // first idle run's pre-run read finds a table with no snapshot.
    let prepared = prepare_catalog_with(&loaded, &mut Secret(secret.clone()), catalog.clone())
        .expect("the credential resolves");
    pre_run_field_ids(&loaded, "idle-pending-1", prepared)
        .expect("the table is read before the run");
    assert!(pending_for_idle("idle-pending-1", Some("run-committed")));
    let published = publish_committed(
        &mut control_for(&loaded),
        &mut Objects::default(),
        &loaded,
        "idle-pending-1",
    )
    .expect("the pending snapshot is published");
    assert!(matches!(
        published[0].outcome,
        Ok(PublishOutcome::Published { .. })
    ));
    // The next idle run reads the table before it runs, as every run does, and finds the committed run
    // published: it makes no catalog request after that read.
    let prepared = prepare_catalog_with(&loaded, &mut Secret(secret), catalog.clone())
        .expect("the credential resolves");
    pre_run_field_ids(&loaded, "idle-pending-2", prepared)
        .expect("the table is read before the run");
    let after_pre_run = catalog.requests().len();
    assert!(!pending_for_idle("idle-pending-2", Some("run-committed")));
    forget_pre_run("idle-pending-2");
    assert_eq!(catalog.requests().len(), after_pre_run);
}

/// The data file paths a manifest names, decoded from its Avro bytes.
fn manifest_paths(bytes: &[u8]) -> Vec<String> {
    runnel_formats::iceberg::decode_data_manifest(bytes)
        .unwrap()
        .into_iter()
        .map(|entry| entry.file.path)
        .collect()
}

/// A publication that failed after its commit leaves the table one snapshot behind the pointer. The next
/// run's snapshot appends every file the table does not list yet: the missed run's and its own, and no file
/// the table already lists. Its summary names the run that committed the newest generation.
#[test]
fn iceberg_the_run_after_a_failed_publication_appends_the_missing_files_and_only_those() {
    let loaded = loaded_with(&rest_catalog(""));
    let catalog = Tables::default();
    let mut objects = Objects::default();
    publish_generations(&catalog, &loaded, &mut objects, "missed", 2);
    assert_eq!(catalog.main_of(TABLE), Some(2));

    // Generation 3 committed, but the catalog refused its snapshot: the table stays at 2.
    catalog.refusing.lock().unwrap().insert(TABLE.to_owned());
    let failed = publish_generation(&catalog, &loaded, &mut objects, "missed-3", 3);
    assert!(failed[0].outcome.is_err(), "{failed:?}");
    assert!(
        outcome_line(&failed[0]).contains("publication pending"),
        "{}",
        outcome_line(&failed[0])
    );
    assert_eq!(catalog.main_of(TABLE), Some(2));

    // The next run publishes generation 4, which covers the files of generations 3 and 4.
    catalog.refusing.lock().unwrap().clear();
    let caught_up = publish_generation(&catalog, &loaded, &mut objects, "missed-4", 4);
    assert!(
        matches!(
            caught_up[0].outcome,
            Ok(PublishOutcome::Published { relist: None, .. })
        ),
        "an append, not a full listing: {caught_up:?}"
    );
    assert_eq!(catalog.snapshot_ids(TABLE), vec![1, 2, 4]);
    let metadata = catalog.metadata_of(TABLE);
    let snapshot = metadata["snapshots"]
        .as_array()
        .unwrap()
        .iter()
        .find(|snapshot| snapshot["snapshot-id"] == json!(4))
        .unwrap()
        .clone();
    // Its parent is the snapshot the table held, 2: generation 3 never became a snapshot.
    assert_eq!(snapshot["parent-snapshot-id"], json!(2));
    let summary = &snapshot["summary"];
    assert_eq!(summary["operation"], json!("append"));
    assert_eq!(summary["added-data-files"], json!("2"));
    assert_eq!(summary["total-data-files"], json!("4"));
    assert_eq!(summary["runnel.origin-generation"], json!("4"));
    assert_eq!(summary["runnel.run-id"], json!("run-4"));
    assert_eq!(summary["runnel.pipeline-id"], json!("iceberg-test"));
    assert_eq!(summary["runnel.view-files"], json!("4"));

    // The list carries the two earlier manifests by reference and adds one for the two missing files.
    let list_path = snapshot["manifest-list"]
        .as_str()
        .unwrap()
        .strip_prefix("gs://warehouse-bucket/")
        .unwrap()
        .to_owned();
    let list = runnel_formats::iceberg::decode_manifest_list(&objects.bytes[&list_path]).unwrap();
    assert_eq!(
        list.iter()
            .map(|entry| (entry.added_snapshot_id, entry.added_files_count))
            .collect::<Vec<_>>(),
        vec![(1, 1), (2, 1), (4, 2)]
    );
    let new_manifest = list
        .iter()
        .find(|entry| entry.added_snapshot_id == 4)
        .unwrap();
    let new_manifest_path = new_manifest
        .manifest_path
        .strip_prefix("gs://warehouse-bucket/")
        .unwrap();
    assert_eq!(
        manifest_paths(&objects.bytes[new_manifest_path]),
        vec![
            "gs://warehouse-bucket/data/stream-0/part-3.parquet".to_owned(),
            "gs://warehouse-bucket/data/stream-0/part-4.parquet".to_owned(),
        ]
    );
}

#[test]
fn iceberg_incremental_merge_publishes_append_overwrite_and_skips_unchanged() {
    let fixture = FixtureDir::new();
    let catalog_json = rest_catalog("");
    let source = fixture.write("manifest.json", NATIVE_INCREMENTAL_ITEMS);
    let pipeline = fixture.write(
        "pipeline.json",
        r#"{"id":"iceberg-test","streams":[{"name":"items","sync_mode":"incremental"}]}"#,
    );
    let destination = fixture.write(
        "destination.json",
        &format!(
            r#"{{"type":"gcs","bucket":"warehouse-bucket","format":"parquet","write_mode":"append_deduped","incremental_merge":true,"table":"iceberg","iceberg":{{"catalog":{catalog_json},"namespace":"raw","table":"example_records"}},"schema":{{"type":"object","properties":{{"id":{{"type":"integer"}},"updated_at":{{"type":"string","format":"date-time"}}}}}}}}"#
        ),
    );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let key = loaded
        .plan
        .selected_stream_descriptors()
        .first()
        .unwrap()
        .stream_key
        .clone();
    let catalog = Tables::default();
    let mut objects = Objects::default();

    let publish_view = |objects: &mut Objects, gen_id: u64, run: &str, parts: &[(u64, u64)]| {
        let prepared = prepare_catalog_with(&loaded, &mut Secret(String::new()), catalog.clone())
            .expect("the catalog opens");
        pre_run_field_ids(&loaded, run, prepared).expect("the table is read before the run");
        let mut pointer = CommitPointer::empty();
        let refs = parts
            .iter()
            .map(|(part, records)| runnel_core::commit::ObjectRef {
                path: format!("data/stream-0/part-{part}.parquet"),
                generation: 1,
                sha256: "0".repeat(64),
                bytes: 100,
                records: *records,
            })
            .collect();
        pointer.streams.insert(
            key.clone(),
            StreamView {
                identity: OutputIdentity {
                    schema: "items".to_owned(),
                    format: "parquet".to_owned(),
                },
                objects: refs,
                segments: Vec::new(),
                previous_identities: Vec::new(),
                identity_reset: false,
            },
        );
        pointer.history.push(committed_run(run, &key));
        let mut control = Generation {
            pointer: serde_json::to_vec(&pointer).unwrap(),
            generation: gen_id,
        };
        publish_committed(&mut control, objects, &loaded, run).unwrap()
    };

    // Gen 1: [part-1 (2 rows), part-2 (3 rows)] -> append.
    let o1 = publish_view(&mut objects, 1, "incr-1", &[(1, 2), (2, 3)]);
    assert!(matches!(
        o1[0].outcome,
        Ok(PublishOutcome::Published { relist: None, .. })
    ));

    // Gen 2: new keys only adds part-3 (4 rows) -> append listing only part-3.
    let o2 = publish_view(&mut objects, 2, "incr-2", &[(1, 2), (2, 3), (3, 4)]);
    assert!(matches!(
        o2[0].outcome,
        Ok(PublishOutcome::Published { relist: None, .. })
    ));
    let m2 = catalog.metadata_of(TABLE);
    let s2 = m2["snapshots"].as_array().unwrap().last().unwrap();
    assert_eq!(s2["summary"]["operation"], json!("append"));
    assert_eq!(s2["summary"]["added-data-files"], json!("1"));
    assert_eq!(s2["summary"]["total-data-files"], json!("3"));

    // Gen 3: unchanged view -> AlreadyPublished, zero writes and zero commits.
    let commits_before = commit_bodies(&catalog).len();
    let writes_before = objects.written.len();
    let o3 = publish_view(&mut objects, 3, "incr-3", &[(1, 2), (2, 3), (3, 4)]);
    assert_eq!(o3[0].outcome, Ok(PublishOutcome::AlreadyPublished));
    assert_eq!(commit_bodies(&catalog).len(), commits_before);
    assert_eq!(objects.written.len(), writes_before);

    // Gen 4: part-2 replaced by part-4 (5 rows) -> overwrite with EXISTING part-1, carried part-3, added part-4.
    let o4 = publish_view(&mut objects, 4, "incr-4", &[(1, 2), (3, 4), (4, 5)]);
    assert!(matches!(
        o4[0].outcome,
        Ok(PublishOutcome::Published { relist: None, .. })
    ));
    let m4 = catalog.metadata_of(TABLE);
    let s4 = m4["snapshots"].as_array().unwrap().last().unwrap();
    assert_eq!(s4["summary"]["operation"], json!("overwrite"));
    assert_eq!(s4["summary"]["added-data-files"], json!("1"));
    assert_eq!(s4["summary"]["added-records"], json!("5"));
    assert_eq!(s4["summary"]["deleted-data-files"], json!("1"));
    assert_eq!(s4["summary"]["deleted-records"], json!("3"));
    assert_eq!(s4["summary"]["total-data-files"], json!("3"));
    assert_eq!(s4["summary"]["total-records"], json!("11"));
    let list_path = s4["manifest-list"]
        .as_str()
        .unwrap()
        .strip_prefix("gs://warehouse-bucket/")
        .unwrap()
        .to_owned();
    let list = runnel_formats::iceberg::decode_manifest_list(&objects.bytes[&list_path]).unwrap();
    assert_eq!(list.len(), 3);
    assert_eq!(list[0].existing_files_count, 1);
    assert_eq!(list[1].added_files_count, 1);
    assert_eq!(list[2].added_files_count, 1);
}

#[test]
fn a_run_without_an_iceberg_pre_run_read_has_no_pending_snapshot() {
    assert!(!pending_for_idle(
        "never-read-before-its-run",
        Some("run-committed")
    ));
    assert!(!pending_for_idle("never-read-before-its-run", None));
}

#[test]
fn oversize_pointer_object_fails_the_publication_as_a_pointer_error() {
    use runnel_core::commit::MAX_POINTER_BYTES;

    struct OversizePointer;

    impl CommitControlPort for OversizePointer {
        fn read(&mut self, _: &str, _: Duration) -> Result<Option<VersionedObject>, CommitError> {
            let mut bytes = serde_json::to_vec(&CommitPointer::empty()).unwrap();
            bytes.resize(MAX_POINTER_BYTES + 1, b' ');
            Ok(Some(VersionedObject {
                bytes,
                generation: 1,
            }))
        }

        fn create_immutable(
            &mut self,
            _: &str,
            _: Vec<u8>,
            _: Duration,
        ) -> Result<u64, CommitError> {
            Err(CommitError::StoreFailure)
        }

        fn compare_and_swap(
            &mut self,
            _: &str,
            _: Option<u64>,
            _: Vec<u8>,
            _: Duration,
        ) -> Result<CasResult, CommitError> {
            Err(CommitError::StoreFailure)
        }
    }

    struct RefusedObjects;

    impl ObjectPort for RefusedObjects {
        fn put(&mut self, _: &str, _: Vec<u8>, _: Duration) -> Result<u64, ExecutionError> {
            Err(ExecutionError::Sink)
        }
    }

    impl TableObjectRead for RefusedObjects {
        fn read_table_object(
            &mut self,
            _: &str,
            _: usize,
            _: Duration,
        ) -> Result<Vec<u8>, ExecutionError> {
            Err(ExecutionError::Sink)
        }
    }

    let fixture = FixtureDir::new();
    let source = fixture.write("manifest.json", NATIVE_ITEMS);
    let pipeline = fixture.write(
        "pipeline.json",
        r#"{"id":"iceberg-test","streams":[{"name":"items","sync_mode":"full_refresh"}]}"#,
    );
    let destination = fixture.write(
        "destination.json",
        r#"{"type":"gcs","bucket":"warehouse-bucket","format":"parquet","write_mode":"append","table":"iceberg","iceberg":{"catalog":{"type":"biglake","uri":"https://biglake.googleapis.com/iceberg/v1/restcatalog","warehouse":"bl://projects/test-project/catalogs/test-catalog"},"namespace":"raw","table":"example_records"},"schema":{"type":"object","properties":{"id":{"type":"integer"}}}}"#,
    );
    let loaded = load_files(&source, &pipeline, &destination).unwrap();
    let error = publish_committed(&mut OversizePointer, &mut RefusedObjects, &loaded, "run-1")
        .expect_err("an oversize pointer object is refused");
    assert_eq!(error, "pointer InvalidPointer");
}
