use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use runnel_core::commit::{CommitError, StagedListing};
use runnel_core::execution::{
    Clock, ExecutionError, HttpPort, HttpRequest, HttpResponse, Limits, Mode, RecordSink,
    SecretPort, SecretValue, SelectedStreamDescriptor,
};
use runnel_core::secrets::SecretRef;
use runnel_core::sources::failure::take_failure;
use serde_json::{Map, Value, json};

use super::*;

struct FixedClock;
impl Clock for FixedClock {
    fn now(&self) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-06-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc)
    }
    fn elapsed(&self) -> Duration {
        Duration::ZERO
    }
    fn sleep(&mut self, _: Duration) {}
}

struct UnusedHttp;
impl HttpPort for UnusedHttp {
    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        Err(ExecutionError::Http)
    }
}

/// Answers every reference with one value at one version.
struct FixedSecret;
impl SecretPort for FixedSecret {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Ok(SecretValue {
            version: "v7".to_owned(),
            value: "account-key".to_owned(),
        })
    }
}

/// Answers no reference.
struct NoSecret;
impl SecretPort for NoSecret {
    fn access(&mut self, _: &str, _: Duration) -> Result<SecretValue, ExecutionError> {
        Err(ExecutionError::Secret)
    }
}

#[derive(Default)]
struct NullSink;
impl RecordSink for NullSink {
    fn page(&mut self, _: usize, _: &[Value]) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn owned_page(&mut self, _: usize, _: Vec<Value>) -> Result<(), ExecutionError> {
        Ok(())
    }
}

/// A store with no object: a run that opens it lists nothing and reads nothing.
struct EmptyStore;
impl SourceObjectStore for EmptyStore {
    fn list(&mut self, _: &str, _: usize, _: Duration) -> Result<Vec<StagedListing>, CommitError> {
        Ok(Vec::new())
    }

    fn read_generation(
        &mut self,
        _: &str,
        _: u64,
        _: usize,
        _: Duration,
    ) -> Result<Option<Vec<u8>>, CommitError> {
        Ok(None)
    }
}

/// What the opener was called with.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Opened {
    scheme: String,
    bucket: String,
    config: Map<String, Value>,
    reference: Option<String>,
    secret: Option<String>,
}

type Seen = Arc<Mutex<Vec<Opened>>>;

/// A family over the one scheme `az` whose opener records its calls and opens an empty store.
fn recording_family() -> (FilesSource, Seen) {
    let seen = Seen::default();
    let recorded = Arc::clone(&seen);
    let family = FilesSource {
        schemes: &["az"],
        open: Arc::new(
            move |scheme: &str, bucket: &str, settings: &StoreSettings| {
                recorded.lock().unwrap().push(Opened {
                    scheme: scheme.to_owned(),
                    bucket: bucket.to_owned(),
                    config: settings.config().clone(),
                    reference: settings.secret_reference().map(str::to_owned),
                    secret: settings.secret().map(str::to_owned),
                });
                Ok(Box::new(EmptyStore) as Box<dyn SourceObjectStore>)
            },
        ),
    };
    (family, seen)
}

fn az_document() -> Value {
    json!({
        "api_version": "runnel/v1",
        "kind": "files",
        "format": "parquet",
        "streams": [{"name": "orders", "path": "az://raw-container/exports/orders/"}]
    })
}

/// One run of `family` over `az_document()`, with the pipeline's `config` and the references of
/// its `secrets`, answered by `secrets`.
fn run(
    family: &FilesSource,
    config: &Map<String, Value>,
    references: &BTreeMap<String, SecretRef>,
    secrets: &mut dyn SecretPort,
) -> Result<ExecutionOutcome, ExecutionError> {
    let pipeline = json!({"config": config});
    let plan = family
        .compile_source_document(&az_document(), &pipeline)
        .expect("the document compiles");
    let limits = Limits {
        records: 1_000,
        total_bytes: 1 << 20,
        ..Limits::default()
    };
    family.execute(SourceRunContext {
        config,
        secret_references: references,
        selected_streams: vec![SelectedStreamDescriptor {
            source_index: 0,
            stream_key: "[null,\"orders\"]".into(),
            source_mode: SyncMode::FullRefresh,
            primary_key_paths: Vec::new(),
            cursor_field: None,
        }],
        adapter_plan: Some(&plan.adapter_plan),
        committed_cursor_states: BTreeMap::new(),
        limits: &limits,
        mode: Mode::Extract,
        allow_incremental: false,
        pins: &BTreeMap::new(),
        http: &mut UnusedHttp,
        secrets,
        clock: &mut FixedClock,
        sink: &mut NullSink,
        lease_supervisor: None,
        cancellation: None,
    })
}

fn config(value: Value) -> Map<String, Value> {
    value.as_object().cloned().expect("an object")
}

#[test]
fn the_opener_is_given_the_pipelines_config_and_the_secret_it_named() {
    let (family, seen) = recording_family();
    let settings = config(json!({"account": "devacct", "auth": "shared_key"}));
    let references = BTreeMap::from([(
        "secret".to_owned(),
        SecretRef::from_backend("env:ACCOUNT_KEY".to_owned()),
    )]);
    let outcome = run(&family, &settings, &references, &mut FixedSecret).expect("the run");
    assert_eq!(
        *seen.lock().unwrap(),
        vec![Opened {
            scheme: "az".to_owned(),
            bucket: "raw-container".to_owned(),
            config: settings,
            reference: Some("env:ACCOUNT_KEY".to_owned()),
            secret: Some("account-key".to_owned()),
        }]
    );
    // The version of the secret is recorded with the run, under its reference.
    assert_eq!(
        outcome.secret_pins,
        BTreeMap::from([("env:ACCOUNT_KEY".to_owned(), "v7".to_owned())])
    );
}

#[test]
fn a_pipeline_that_names_no_secret_resolves_none() {
    let (family, seen) = recording_family();
    let settings = config(json!({"account": "devacct", "auth": "managed_identity"}));
    // The secret port would refuse any reference: it is never asked.
    let outcome = run(&family, &settings, &BTreeMap::new(), &mut NoSecret).expect("the run");
    let opened = seen.lock().unwrap();
    assert_eq!(opened.len(), 1);
    assert_eq!((&opened[0].reference, &opened[0].secret), (&None, &None));
    assert!(outcome.secret_pins.is_empty());
}

#[test]
fn a_secret_that_cannot_be_read_stops_the_run_at_the_secret_step() {
    let _ = take_failure();
    let (family, seen) = recording_family();
    let settings = config(json!({"account": "devacct"}));
    let references = BTreeMap::from([(
        "secret".to_owned(),
        SecretRef::from_backend("env:ACCOUNT_KEY".to_owned()),
    )]);
    let result = run(&family, &settings, &references, &mut NoSecret);
    assert!(matches!(result, Err(ExecutionError::Secret)));
    // No store was opened.
    assert!(seen.lock().unwrap().is_empty());
    let failure = take_failure().expect("the failure is noted");
    assert_eq!((failure.component, failure.step), ("files", "secret"));
}

#[test]
fn a_store_that_cannot_be_opened_stops_the_run_at_the_store_open_step() {
    let _ = take_failure();
    let family = FilesSource {
        schemes: &["az"],
        open: Arc::new(|_: &str, _: &str, _: &StoreSettings| Err(ExecutionError::Configuration)),
    };
    let settings = config(json!({"account": "devacct"}));
    let result = run(&family, &settings, &BTreeMap::new(), &mut NoSecret);
    assert!(matches!(result, Err(ExecutionError::Configuration)));
    let failure = take_failure().expect("the failure is noted");
    assert_eq!((failure.component, failure.step), ("files", "store_open"));
}

#[test]
fn an_az_stream_needs_the_storage_account_in_the_pipelines_config() {
    let (family, _) = recording_family();
    for pipeline in [
        json!({}),
        json!({"config": {}}),
        json!({"config": {"account": ""}}),
        json!({"config": {"account": 7}}),
    ] {
        let refusal = family
            .compile_source_document(&az_document(), &pipeline)
            .expect_err("no account");
        assert_eq!(refusal.code, "RNL-FILES-STORE-CONFIG-INVALID", "{pipeline}");
        assert_eq!(refusal.path, "/config/account");
    }
    assert!(
        family
            .compile_source_document(&az_document(), &json!({"config": {"account": "devacct"}}))
            .is_ok()
    );
}

#[test]
fn a_stream_of_another_store_needs_no_account() {
    let family = FilesSource {
        schemes: &["gs", "s3"],
        open: Arc::new(|_: &str, _: &str, _: &StoreSettings| Err(ExecutionError::Configuration)),
    };
    for path in ["gs://raw-bucket/exports/", "s3://raw-bucket/exports/"] {
        let document = json!({
            "api_version": "runnel/v1", "kind": "files", "format": "parquet",
            "streams": [{"name": "orders", "path": path}]
        });
        assert!(
            family
                .compile_source_document(&document, &json!({}))
                .is_ok(),
            "{path}"
        );
    }
}

#[test]
fn the_specification_takes_the_store_settings_and_nothing_else() {
    let (family, _) = recording_family();
    let specification = family.specification().expect("a specification");
    let schema = &specification["connection_specification"];
    assert_eq!(schema["additionalProperties"], json!(false));
    let mut names: Vec<&str> = schema["properties"]
        .as_object()
        .expect("properties")
        .keys()
        .map(String::as_str)
        .collect();
    names.sort_unstable();
    assert_eq!(
        names,
        [
            "account",
            "allow_insecure_loopback",
            "auth",
            "client_id",
            "endpoint",
            "region",
            "secret"
        ]
    );
    assert!(schema.get("required").is_none());
}
